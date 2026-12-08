//! `ClickHouse` HTTP 客户端与连接池（默认端口 8123）。
//!
//! - [`ClickHouseClient`]：单连接语义，同步构造，内置并发额度为 1（请求串行化）。
//! - [`ClickHousePool`]：并发受控，异步 [`ClickHousePool::connect`] 构造，
//!   以 `max_in_flight` 作为全局背压额度。
//!
//! 两者共享同一套请求原语：`execute`（DDL/DML）、`query` /
//! `query_with_params`（返回行）、`insert_json_each_row` / `insert_batch`（写入）。

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use std::sync::Arc;

use serde_json::Value;
use tokio::sync::Semaphore;

use crate::config::ClickHouseConfig;
use crate::error::{ClickHouseError, ClickHouseResult};

/// 错误响应最多读取的字节数（超限部分直接丢弃，避免无界读取）。
const ERROR_RESPONSE_CAPTURE_LIMIT: usize = 4096;
/// 单连接客户端的并发额度。
const CLIENT_PERMITS: usize = 1;
/// SQL 标识符最大长度。
const MAX_IDENT_LEN: usize = 192;

/// 批量插入选项。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchInsertOptions {
    /// 每个 HTTP 请求最大行数（0 会被抬升为 1）。
    pub max_rows_per_chunk: usize,
    /// 每个 HTTP 请求最大字节数（0 表示不限制；单行超限时仍单独成块）。
    pub max_bytes_per_chunk: usize,
    /// 单次 [`ClickHousePool::insert_batch`] 允许的最大总行数（0 表示不限制）。
    pub batch_size: usize,
    /// 白名单内的 `ClickHouse` HTTP 查询参数设置（请求发起前校验并附加到 URL）。
    pub http_settings: BTreeMap<String, String>,
}

impl Default for BatchInsertOptions {
    fn default() -> Self {
        Self {
            max_rows_per_chunk: 1000,
            max_bytes_per_chunk: 0,
            batch_size: 0,
            http_settings: BTreeMap::new(),
        }
    }
}

impl BatchInsertOptions {
    /// 设置每个 HTTP 请求的最大行数。
    #[must_use]
    pub fn max_rows_per_chunk(mut self, max_rows_per_chunk: usize) -> Self {
        self.max_rows_per_chunk = max_rows_per_chunk;
        self
    }

    /// 设置每个 HTTP 请求的最大字节数（0 表示不限制）。
    #[must_use]
    pub fn max_bytes_per_chunk(mut self, max_bytes_per_chunk: usize) -> Self {
        self.max_bytes_per_chunk = max_bytes_per_chunk;
        self
    }

    /// 设置单次批量插入允许的最大总行数（0 表示不限制）。
    #[must_use]
    pub fn batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    /// 追加一项白名单内的 `ClickHouse` HTTP 查询设置（请求发起前校验）。
    #[must_use]
    pub fn with_http_setting(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.http_settings.insert(key.into(), value.into());
        self
    }
}

/// 查询与语句执行选项（承载白名单 `ClickHouse` HTTP 查询参数设置）。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct QueryOptions {
    /// 白名单内的 `ClickHouse` HTTP 查询参数设置（请求发起前校验并附加到 URL）。
    pub http_settings: BTreeMap<String, String>,
}

impl QueryOptions {
    /// 追加一项白名单内的 `ClickHouse` HTTP 查询设置（请求发起前校验）。
    #[must_use]
    pub fn with_http_setting(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.http_settings.insert(key.into(), value.into());
        self
    }
}

/// 查询结果输出格式（对应 `ClickHouse` `FORMAT` 子句）。
///
/// 只覆盖行式文本协议族；二进制 `Native` 等格式不在本枚举范围内。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum OutputFormat {
    /// `TabSeparated`：制表符分隔，`query` 系列方法的现有行为。
    #[default]
    TabSeparated,
    /// `JSONEachRow`：每行一个 JSON object。
    JsonEachRow,
    /// `JSONCompact`：紧凑 JSON 数组（含列名行）。
    JsonCompact,
    /// `JSONCompactEachRowWithNames`：每行一个 JSON object，键为列名。
    JsonCompactEachRowWithNames,
    /// `CSV`：逗号分隔。
    Csv,
    /// `CSVWithNames`：首行列名的逗号分隔。
    CsvWithNames,
}

impl OutputFormat {
    /// `ClickHouse` `FORMAT` 子句使用的格式名。
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TabSeparated => "TabSeparated",
            Self::JsonEachRow => "JSONEachRow",
            Self::JsonCompact => "JSONCompact",
            Self::JsonCompactEachRowWithNames => "JSONCompactEachRowWithNames",
            Self::Csv => "CSV",
            Self::CsvWithNames => "CSVWithNames",
        }
    }
}

/// 分页读选项。
///
/// 每页通过一次独立 HTTP 请求获取，调用方逐页消费，单页内存占用有界；
/// 不同页之间不共享事务快照，并发写入可能导致页间数据漂移——需要稳定快照时
/// 应在 SQL 内使用 `ORDER BY` 并接受「分页期间数据变化」的语义，或改用
/// `FINAL` / 时间分区等服务端一致性手段（本 crate 不做快照保证）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchReadOptions {
    /// 每页最大行数（0 会被抬升为 1）。
    pub page_size: usize,
    /// 最大页数（0 表示不限；达到上限后正常返回 `Ok(())`）。
    pub max_pages: usize,
}

impl Default for BatchReadOptions {
    fn default() -> Self {
        Self {
            page_size: 1000,
            max_pages: 0,
        }
    }
}

impl BatchReadOptions {
    /// 设置每页最大行数。
    #[must_use]
    pub fn page_size(mut self, page_size: usize) -> Self {
        self.page_size = page_size;
        self
    }

    /// 设置最大页数（0 表示不限）。
    #[must_use]
    pub fn max_pages(mut self, max_pages: usize) -> Self {
        self.max_pages = max_pages;
        self
    }
}

/// 连接池 / 客户端运行时快照。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClickHousePoolStats {
    /// 并发额度上限（连接池为 `max_in_flight`，单连接客户端为 1）。
    pub total: usize,
    /// 当前可立即使用的额度。
    pub open: usize,
    /// 正在执行的请求数。
    pub in_flight: usize,
    /// 正在等待额度的请求数。
    pub waiters: usize,
    /// 累计成功完成的请求数。
    pub ok: u64,
    /// 累计失败的请求数。
    pub error: u64,
    /// 是否已关闭。
    pub closed: bool,
}

/// 健康检查结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClickHouseHealth {
    /// `SELECT 1` 是否成功。
    pub healthy: bool,
    /// 服务端版本（`SELECT version()`；失败时为 `None`）。
    pub version: Option<String>,
    /// `SELECT 1` 往返耗时（毫秒）。
    pub latency_ms: u64,
}

/// 单连接 `ClickHouse` HTTP 客户端。
///
/// 内部为 `Arc`，克隆廉价；请求串行化（并发额度 1）。
#[derive(Clone)]
pub struct ClickHouseClient {
    inner: Arc<Inner>,
}

/// 并发受控的 `ClickHouse` HTTP 连接池。
///
/// 复用同一个 `reqwest::Client` 连接池，并以信号量限制全局 in-flight 请求数。
/// 内部为 `Arc`，克隆廉价；[`ClickHousePool::close`] 后拒绝新请求。
#[derive(Clone)]
pub struct ClickHousePool {
    inner: Arc<Inner>,
}

impl ClickHouseClient {
    /// 同步构造客户端：仅做配置校验与 HTTP 客户端构造，**不发起网络请求**。
    ///
    /// TLS CA / 客户端证书文件在此时读取，因此缺文件会立即返回
    /// [`ClickHouseError::Config`]。
    ///
    /// # Errors
    ///
    /// 配置未通过校验、TLS 证书文件无法读取或 HTTP 客户端构建失败时返回 [`ClickHouseError::Config`]。
    pub fn new(config: ClickHouseConfig) -> ClickHouseResult<Self> {
        Ok(Self {
            inner: Arc::new(Inner::new(config, CLIENT_PERMITS)?),
        })
    }
}

impl ClickHousePool {
    /// 按配置建立连接池，并执行一次 `ping` 验证连通性。
    ///
    /// # Errors
    ///
    /// 配置非法、TLS 材料读取失败、后台构建任务异常或首次 `ping` 探测失败时返回对应 [`ClickHouseError`]。
    pub async fn connect(config: ClickHouseConfig) -> ClickHouseResult<Self> {
        let permits = config.max_in_flight;
        let build_config = config.clone();
        // 构造过程会同步读取 PEM 文件，放到阻塞线程池避免卡住异步运行时。
        let inner = tokio::task::spawn_blocking(move || Inner::new(build_config, permits))
            .await
            .map_err(|error| {
                ClickHouseError::Connection(format!("HTTP 客户端构建任务失败: {error}"))
            })??;
        let pool = Self {
            inner: Arc::new(inner),
        };
        pool.ping().await?;
        Ok(pool)
    }

    /// 从环境变量加载配置并建立连接池。
    ///
    /// # Errors
    ///
    /// 环境变量解析失败、配置非法或首次 `ping` 连通性校验失败时返回对应 [`ClickHouseError`]。
    pub async fn connect_from_env() -> ClickHouseResult<Self> {
        Self::connect(ClickHouseConfig::from_env()?).await
    }
}

/// 为 [`ClickHouseClient`] 与 [`ClickHousePool`] 生成同一套数据面 API。
macro_rules! impl_connection_api {
    ($ty:ident) => {
        impl $ty {
            /// 健康检查：执行 `SELECT 1`，成功返回 `Ok(())`。
            ///
            /// # Errors
            ///
            /// 连接已关闭、网络传输超时/失败、远端返回错误或响应不符合协议时返回对应 [`ClickHouseError`]。
            pub async fn ping(&self) -> ClickHouseResult<()> {
                self.inner.ping().await
            }

            /// 健康检查：返回结构化结果（不因失败返回 `Err`）。
            ///
            /// `healthy` 为 `SELECT 1` 是否成功；`version` 取自 `SELECT version()`，
            /// 失败时为 `None`；`latency_ms` 为 `SELECT 1` 的往返耗时。
            pub async fn health_check(&self) -> ClickHouseHealth {
                self.inner.health_check().await
            }

            /// 执行不返回结果集的 SQL（DDL / DML）。
            ///
            /// # Errors
            ///
            /// 连接已关闭、等待并发许可超时、网络传输失败或远端返回 HTTP 错误时返回对应 [`ClickHouseError`]。
            pub async fn execute(&self, sql: &str) -> ClickHouseResult<()> {
                let empty = BTreeMap::new();
                let _ = self.inner.post_query(sql, None, &[], &empty).await?;
                Ok(())
            }

            /// 带白名单 HTTP 设置执行不返回结果集的 SQL（DDL / DML）。
            ///
            /// # Errors
            ///
            /// `options.http_settings` 含非法设置、连接已关闭或请求执行失败时返回对应 [`ClickHouseError`]。
            pub async fn execute_with_options(
                &self,
                sql: &str,
                options: &QueryOptions,
            ) -> ClickHouseResult<()> {
                validate_http_settings(&options.http_settings)?;
                let _ = self
                    .inner
                    .post_query(sql, None, &[], &options.http_settings)
                    .await?;
                Ok(())
            }

            /// 执行查询并返回原始响应文本（`ClickHouse` 默认 `TabSeparated`）。
            ///
            /// 瞬时错误按 [`RetryConfig`](crate::RetryConfig) 自动重试；
            /// 永久错误立即上抛。
            ///
            /// # Errors
            ///
            /// 连接已关闭、重试耗尽后仍传输失败或远端返回错误时返回对应 [`ClickHouseError`]。
            pub async fn query_text(&self, sql: &str) -> ClickHouseResult<String> {
                let empty = BTreeMap::new();
                self.inner.post_query_read(sql, &[], &empty).await
            }

            /// 执行查询并按行返回结果（`TabSeparated`）。
            ///
            /// 重试语义同 [`query_text`](Self::query_text)。
            ///
            /// # Errors
            ///
            /// 查询执行失败时返回对应 [`ClickHouseError`]。
            pub async fn query(&self, sql: &str) -> ClickHouseResult<Vec<Vec<String>>> {
                let empty = BTreeMap::new();
                let text = self.inner.post_query_read(sql, &[], &empty).await?;
                Ok(parse_tab_separated_rows(&text))
            }

            /// 带查询参数执行查询并按行返回结果。
            ///
            /// 参数以 `param_<name>=<value>` 形式传入，SQL 中用 `{name:Type}` 引用；
            /// 参数名必须是字母/数字/下划线组合。
            ///
            /// 重试语义同 [`query_text`](Self::query_text)。
            ///
            /// # Errors
            ///
            /// 参数名非法或查询执行失败时返回对应 [`ClickHouseError`]。
            pub async fn query_with_params(
                &self,
                sql: &str,
                params: &[(&str, &str)],
            ) -> ClickHouseResult<Vec<Vec<String>>> {
                validate_params(params)?;
                let empty = BTreeMap::new();
                let text = self.inner.post_query_read(sql, params, &empty).await?;
                Ok(parse_tab_separated_rows(&text))
            }

            /// 带查询参数与白名单 HTTP 设置执行查询并按行返回结果。
            ///
            /// 参数规则同 [`query_with_params`](Self::query_with_params)；
            /// `options.http_settings` 仅允许安全白名单内的 `ClickHouse` HTTP 设置项。
            ///
            /// # Errors
            ///
            /// 参数名或 HTTP 设置非法、连接已关闭或查询执行失败时返回对应 [`ClickHouseError`]。
            pub async fn query_with_options(
                &self,
                sql: &str,
                params: &[(&str, &str)],
                options: &QueryOptions,
            ) -> ClickHouseResult<Vec<Vec<String>>> {
                validate_params(params)?;
                validate_http_settings(&options.http_settings)?;
                let text = self
                    .inner
                    .post_query_read(sql, params, &options.http_settings)
                    .await?;
                Ok(parse_tab_separated_rows(&text))
            }

            /// 以 `JSONEachRow` 写入若干行；`rows` 中每个 `Value` 必须是 object。
            ///
            /// `table` **有意强制要求裸表名**（禁止 `.` 分隔符，例如 `db.table`）：
            /// 目标数据库统一由 [`ClickHouseConfig::database`] 经 HTTP `database` 查询参数指定。
            ///
            /// 空 `rows` 直接返回 `Ok(())`（不发起请求）。
            ///
            /// # Errors
            ///
            /// 表名非法、行数据不是 JSON object、连接已关闭或写入请求失败时返回对应 [`ClickHouseError`]。
            pub async fn insert_json_each_row(
                &self,
                table: &str,
                rows: &[Value],
            ) -> ClickHouseResult<()> {
                validate_ident(table)?;
                if rows.is_empty() {
                    return Ok(());
                }
                let body = join_lines(&encode_rows(rows)?);
                let sql = format!("INSERT INTO {table} FORMAT JSONEachRow");
                let empty = BTreeMap::new();
                let _ = self
                    .inner
                    .post_query(&sql, Some(body.as_str()), &[], &empty)
                    .await?;
                Ok(())
            }

            /// 分块批量写入：按 `max_rows_per_chunk` / `max_bytes_per_chunk` 切分，
            /// 每个分块发出一次独立的 HTTP 请求，并附带 `options.http_settings` 白名单设置。
            ///
            /// `table` **有意强制要求裸表名**（禁止 `.` 分隔符，例如 `db.table`）：
            /// 目标数据库统一由 [`ClickHouseConfig::database`] 经 HTTP `database` 查询参数指定。
            ///
            /// 空 `rows` 直接返回 `Ok(())`（仍先校验 `table` 与 `options.http_settings`）；
            /// 总行数超过 `batch_size`（非 0 时）返回 [`ClickHouseError::Invalid`]。
            ///
            /// # Errors
            ///
            /// 表名或 HTTP 设置非法、总行数超过 `batch_size`、行数据非法或任一分块写入失败时返回对应 [`ClickHouseError`]。
            pub async fn insert_batch(
                &self,
                table: &str,
                rows: &[Value],
                options: BatchInsertOptions,
            ) -> ClickHouseResult<()> {
                validate_ident(table)?;
                validate_http_settings(&options.http_settings)?;
                if rows.is_empty() {
                    return Ok(());
                }
                if options.batch_size > 0 && rows.len() > options.batch_size {
                    return Err(ClickHouseError::Invalid(format!(
                        "批量插入行数 {} 超过 batch_size={}",
                        rows.len(),
                        options.batch_size
                    )));
                }
                let encoded = encode_rows(rows)?;
                let sql = format!("INSERT INTO {table} FORMAT JSONEachRow");
                for (start, end) in chunk_ranges(encoded.len(), options.max_rows_per_chunk) {
                    for (chunk_start, chunk_end) in
                        split_by_bytes(&encoded, start, end, options.max_bytes_per_chunk)
                    {
                        let body = join_lines(&encoded[chunk_start..chunk_end]);
                        let _ = self
                            .inner
                            .post_query(&sql, Some(body.as_str()), &[], &options.http_settings)
                            .await?;
                    }
                }
                Ok(())
            }

            /// 以指定输出格式执行查询并返回原始响应文本。
            ///
            /// `sql` 末尾不得自带 `FORMAT` 子句（由本方法统一追加）；
            /// 响应正文不回显到错误消息。
            ///
            /// 重试语义同 [`query_text`](Self::query_text)。
            ///
            /// # Errors
            ///
            /// `sql` 为空或查询执行失败时返回对应 [`ClickHouseError`]。
            pub async fn query_with_format(
                &self,
                sql: &str,
                format: OutputFormat,
            ) -> ClickHouseResult<String> {
                let empty = BTreeMap::new();
                let text = self
                    .inner
                    .post_query_read(&sql_with_format(sql, format)?, &[], &empty)
                    .await?;
                Ok(text)
            }

            /// 带查询参数 + 指定输出格式执行查询并返回原始响应文本。
            ///
            /// 参数规则同 [`query_with_params`](Self::query_with_params)；
            /// `sql` 末尾不得自带 `FORMAT` 子句。
            ///
            /// # Errors
            ///
            /// 参数名非法、`sql` 为空或查询执行失败时返回对应 [`ClickHouseError`]。
            pub async fn query_with_format_and_params(
                &self,
                sql: &str,
                format: OutputFormat,
                params: &[(&str, &str)],
            ) -> ClickHouseResult<String> {
                validate_params(params)?;
                let empty = BTreeMap::new();
                let text = self
                    .inner
                    .post_query_read(&sql_with_format(sql, format)?, params, &empty)
                    .await?;
                Ok(text)
            }

            /// 以 `JSONEachRow` 执行查询并把每行解析为 JSON object。
            ///
            /// 任一行不是合法 JSON 时返回 [`ClickHouseError::Serialization`]，
            /// 错误消息不回显响应正文。
            ///
            /// # Errors
            ///
            /// `sql` 为空、查询执行失败或响应行 JSON 解析失败时返回对应 [`ClickHouseError`]。
            pub async fn query_json_each_row(&self, sql: &str) -> ClickHouseResult<Vec<Value>> {
                let text = self
                    .query_with_format(sql, OutputFormat::JsonEachRow)
                    .await?;
                parse_json_each_row(&text)
            }

            /// 带查询参数以 `JSONEachRow` 执行查询并解析为 JSON object 列表。
            ///
            /// # Errors
            ///
            /// 参数名非法、`sql` 为空、查询执行失败或响应行 JSON 解析失败时返回对应 [`ClickHouseError`]。
            pub async fn query_json_each_row_with_params(
                &self,
                sql: &str,
                params: &[(&str, &str)],
            ) -> ClickHouseResult<Vec<Value>> {
                let text = self
                    .query_with_format_and_params(sql, OutputFormat::JsonEachRow, params)
                    .await?;
                parse_json_each_row(&text)
            }

            /// 分页读：按 `page_size` 逐页请求，每页解析为 `TabSeparated` 行列后
            /// 交给回调 `f` 消费；某页返回行数不足 `page_size` 时结束。
            ///
            /// `sql` 不得包含 `LIMIT` / `OFFSET` / `FORMAT` 子句（分页子句由本方法
            /// 追加）；为获得确定性页序，`sql` 应包含 `ORDER BY`。页数达到
            /// `options.max_pages`（非 0 时）后正常返回 `Ok(())`。
            ///
            /// 回调返回 `Err` 时立即中止并上抛；每次取页走读路径重试语义。
            ///
            /// # Errors
            ///
            /// `sql` 为空或包含冲突子句、某页查询失败或回调 `f` 返回错误时返回对应 [`ClickHouseError`]。
            pub async fn for_each_page<F, Fut>(
                &self,
                sql: &str,
                options: BatchReadOptions,
                mut f: F,
            ) -> ClickHouseResult<()>
            where
                F: FnMut(Vec<Vec<String>>) -> Fut,
                Fut: Future<Output = ClickHouseResult<()>>,
            {
                self.for_each_page_impl(sql, &[], options, &mut f).await
            }

            /// 带查询参数的分页读，规则同 [`for_each_page`](Self::for_each_page)。
            ///
            /// # Errors
            ///
            /// 参数名非法、`sql` 非法、某页查询失败或回调 `f` 返回错误时返回对应 [`ClickHouseError`]。
            pub async fn for_each_page_with_params<F, Fut>(
                &self,
                sql: &str,
                params: &[(&str, &str)],
                options: BatchReadOptions,
                f: F,
            ) -> ClickHouseResult<()>
            where
                F: FnMut(Vec<Vec<String>>) -> Fut,
                Fut: Future<Output = ClickHouseResult<()>>,
            {
                validate_params(params)?;
                let mut f = f;
                self.for_each_page_impl(sql, params, options, &mut f).await
            }

            /// 分页读的共享实现：`params` 已校验，`f` 逐页接收解析后的行。
            async fn for_each_page_impl<F, Fut>(
                &self,
                sql: &str,
                params: &[(&str, &str)],
                options: BatchReadOptions,
                f: &mut F,
            ) -> ClickHouseResult<()>
            where
                F: FnMut(Vec<Vec<String>>) -> Fut,
                Fut: Future<Output = ClickHouseResult<()>>,
            {
                let base = normalize_page_sql(sql)?;
                let page_size = options.page_size.max(1);
                let mut offset = 0usize;
                let mut pages = 0usize;
                loop {
                    if options.max_pages > 0 && pages >= options.max_pages {
                        return Ok(());
                    }
                    let empty = BTreeMap::new();
                    let page_sql = format!("{base} LIMIT {page_size} OFFSET {offset}");
                    let text = self
                        .inner
                        .post_query_read(&page_sql, params, &empty)
                        .await?;
                    let rows = parse_tab_separated_rows(&text);
                    let drained = rows.len() < page_size;
                    if !rows.is_empty() {
                        f(rows).await?;
                    }
                    pages += 1;
                    offset = offset.saturating_add(page_size);
                    if drained {
                        return Ok(());
                    }
                }
            }

            /// 当前统计快照。
            #[must_use]
            pub fn stats(&self) -> ClickHousePoolStats {
                self.inner.stats()
            }

            /// 是否已关闭。
            #[must_use]
            pub fn is_closed(&self) -> bool {
                self.inner.is_closed()
            }

            /// 关闭：拒绝后续请求，等待在途操作结束后返回（连接由 `Drop` 回收）。
            ///
            /// # Errors
            ///
            /// 等待在途请求排空超时时返回 [`ClickHouseError::Timeout`]，信号量异常关闭时返回 [`ClickHouseError::Closed`]。
            pub async fn close(&self) -> ClickHouseResult<()> {
                self.inner.close().await
            }

            /// 当前配置（密码已脱敏，仅 `Debug` 可见 `***`）。
            #[must_use]
            pub fn config(&self) -> &ClickHouseConfig {
                &self.inner.config
            }
        }
    };
}

impl_connection_api!(ClickHouseClient);
impl_connection_api!(ClickHousePool);

impl std::fmt::Debug for ClickHouseClient {
    /// 只打印句柄名与统计快照（不含配置与凭据）。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHouseClient")
            .field("stats", &self.inner.stats())
            .finish()
    }
}

impl std::fmt::Debug for ClickHousePool {
    /// 只打印句柄名与统计快照（不含配置与凭据）。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClickHousePool")
            .field("stats", &self.inner.stats())
            .finish()
    }
}

/// 共享的连接状态：HTTP 客户端、配置、背压信号量与统计计数。
struct Inner {
    http: reqwest::Client,
    config: ClickHouseConfig,
    sem: Arc<Semaphore>,
    total: usize,
    in_flight: AtomicUsize,
    waiters: AtomicUsize,
    ok: AtomicU64,
    error: AtomicU64,
    closed: AtomicBool,
}

/// 解析 `ClickHouse` 默认 `TabSeparated` 文本为行列。
///
/// 跳过空行；按 tab 分列。纯函数。
///
/// # Examples
///
/// ```
/// use clickhousex::parse_tab_separated_rows;
///
/// let rows = parse_tab_separated_rows("id\tname\n1\tfoo\n\n");
/// assert_eq!(
///     rows,
///     vec![
///         vec!["id".to_owned(), "name".to_owned()],
///         vec!["1".to_owned(), "foo".to_owned()],
///     ]
/// );
/// ```
#[must_use]
pub fn parse_tab_separated_rows(text: &str) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for line in text.lines() {
        if line.is_empty() {
            continue;
        }
        rows.push(line.split('\t').map(str::to_owned).collect());
    }
    rows
}

/// 解析 `ClickHouse` `JSONEachRow` 响应为 JSON 值列表。
///
/// 跳过空行；任一行不是合法 JSON 时返回 [`ClickHouseError::Serialization`]，
/// 错误消息不回显响应正文。纯函数。
///
/// # Errors
///
/// 任一非空行 JSON 解析失败时返回 [`ClickHouseError::Serialization`]。
pub fn parse_json_each_row(text: &str) -> ClickHouseResult<Vec<Value>> {
    let mut rows = Vec::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        rows.push(serde_json::from_str(line).map_err(|_| {
            ClickHouseError::Serialization(
                "JSONEachRow 响应行解析失败（响应正文已省略）".to_owned(),
            )
        })?);
    }
    Ok(rows)
}

/// 计算分块范围：`(start, end)` 半开区间。
///
/// `max_per_chunk` 为 0 时抬升为 1；`total` 为 0 时返回空。纯函数。
#[must_use]
pub fn chunk_ranges(total: usize, max_per_chunk: usize) -> Vec<(usize, usize)> {
    if total == 0 {
        return Vec::new();
    }
    let size = max_per_chunk.max(1);
    let mut ranges = Vec::new();
    let mut start = 0;
    while start < total {
        let end = (start + size).min(total);
        ranges.push((start, end));
        start = end;
    }
    ranges
}

/// 构造查询 URL（纯函数，不含网络 IO）。
///
/// 始终附带 `database` 查询参数；当 [`ClickHouseConfig::auth_in_url`] 为 `true`
/// 时附带 `user` / `password`；`params` 以 `param_<name>` 追加。
///
/// # Errors
///
/// 配置的 host/port 无法构成合法 URL，或参数名非法时返回
/// [`ClickHouseError::Config`] / [`ClickHouseError::Invalid`]。
pub fn build_query_url(
    config: &ClickHouseConfig,
    params: &[(&str, &str)],
) -> ClickHouseResult<String> {
    validate_params(params)?;
    let empty = BTreeMap::new();
    Ok(build_url(config, params, &empty)?.to_string())
}

/// 构造带白名单 HTTP 查询设置的请求 URL（纯函数，不含网络 IO）。
///
/// 在 [`build_query_url`] 基础上校验并附加白名单 HTTP 设置项到查询参数。
///
/// # Errors
///
/// 配置非法、参数名非法、设置键不在安全白名单内或值含控制字符时返回
/// [`ClickHouseError::Config`] / [`ClickHouseError::Invalid`]。
pub fn build_query_url_with_settings(
    config: &ClickHouseConfig,
    params: &[(&str, &str)],
    settings: &BTreeMap<String, String>,
) -> ClickHouseResult<String> {
    validate_params(params)?;
    Ok(build_url(config, params, settings)?.to_string())
}

mod inner;
mod transport;

use transport::{
    build_url, encode_rows, join_lines, normalize_page_sql, split_by_bytes, sql_with_format,
    validate_http_settings, validate_ident, validate_params,
};

// 仅测试段使用（`mtLS` 与 HTTP 错误映射的用例）。
#[cfg(test)]
use transport::{build_http_client, map_http_error};

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    use reqwest::StatusCode;

    use super::transport::clickhouse_server_code;

    fn local_config(max_in_flight: usize) -> ClickHouseConfig {
        ClickHouseConfig::builder()
            .host("127.0.0.1")
            .http_port(1)
            .timeout(Duration::from_millis(200))
            .acquire_timeout(Duration::from_millis(200))
            .max_in_flight(max_in_flight)
            .build()
            .expect("测试配置必须有效")
    }

    #[test]
    fn batch_options_default_and_builders() {
        let options = BatchInsertOptions::default();
        assert_eq!(options.max_rows_per_chunk, 1000);
        assert_eq!(options.max_bytes_per_chunk, 0);
        assert_eq!(options.batch_size, 0);
        assert!(options.http_settings.is_empty());

        let tuned = BatchInsertOptions::default()
            .max_rows_per_chunk(2)
            .max_bytes_per_chunk(64)
            .batch_size(10)
            .with_http_setting("async_insert", "1")
            .with_http_setting("wait_for_async_insert", "1");
        assert_eq!(tuned.max_rows_per_chunk, 2);
        assert_eq!(tuned.max_bytes_per_chunk, 64);
        assert_eq!(tuned.batch_size, 10);
        assert_eq!(
            tuned.http_settings.get("async_insert").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            tuned
                .http_settings
                .get("wait_for_async_insert")
                .map(String::as_str),
            Some("1")
        );

        let query_opts = QueryOptions::default()
            .with_http_setting("readonly", "1")
            .with_http_setting("max_execution_time", "15");
        assert_eq!(
            query_opts.http_settings.get("readonly").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            query_opts
                .http_settings
                .get("max_execution_time")
                .map(String::as_str),
            Some("15")
        );
    }

    #[test]
    fn chunk_ranges_concrete_sizes() {
        assert_eq!(chunk_ranges(0, 10), Vec::new());
        assert_eq!(chunk_ranges(5, 10), vec![(0, 5)]);
        assert_eq!(chunk_ranges(5, 2), vec![(0, 2), (2, 4), (4, 5)]);
        assert_eq!(chunk_ranges(3, 1), vec![(0, 1), (1, 2), (2, 3)]);
        assert_eq!(chunk_ranges(2, 0), vec![(0, 1), (1, 2)]);
        assert_eq!(chunk_ranges(7, 3), vec![(0, 3), (3, 6), (6, 7)]);
    }

    #[test]
    fn parse_tab_separated_rows_skips_blank_lines() {
        let rows = parse_tab_separated_rows("a\tb\n\nc\td\te\n");
        assert_eq!(
            rows,
            vec![
                vec!["a".to_owned(), "b".to_owned()],
                vec!["c".to_owned(), "d".to_owned(), "e".to_owned()]
            ]
        );
        assert_eq!(parse_tab_separated_rows(""), Vec::<Vec<String>>::new());
        assert_eq!(
            parse_tab_separated_rows("\n\n\n"),
            Vec::<Vec<String>>::new()
        );
    }

    #[test]
    fn split_by_bytes_keeps_progress_for_oversized_line() {
        let encoded = vec!["a".repeat(10), "b".repeat(4), "c".repeat(4)];
        assert_eq!(split_by_bytes(&encoded, 0, 3, 0), vec![(0, 3)]);
        // 单行 11 字节已超过上限，仍须单独成块。
        assert_eq!(split_by_bytes(&encoded, 0, 3, 12), vec![(0, 1), (1, 3)]);
        assert_eq!(split_by_bytes(&encoded, 1, 3, 100), vec![(1, 3)]);
        assert_eq!(split_by_bytes(&encoded, 2, 2, 5), vec![(2, 2)]);
    }

    #[test]
    fn build_query_url_contains_database_and_params() {
        let config = local_config(4);
        let url = build_query_url(&config, &[("id", "42")]).expect("URL 构造");
        assert!(url.starts_with("http://127.0.0.1:1/?"), "url={url}");
        assert!(url.contains("database=default"));
        assert!(url.contains("param_id=42"));
        assert!(!url.contains("password"), "默认不把凭据放进 URL");

        let auth_in_url = ClickHouseConfig::builder()
            .host("127.0.0.1")
            .user("writer")
            .password("s3cret")
            .auth_in_url(true)
            .build()
            .expect("配置有效");
        let url = build_query_url(&auth_in_url, &[]).expect("URL 构造");
        assert!(url.contains("user=writer"));
        assert!(url.contains("password=s3cret"));

        assert!(build_query_url(&config, &[("bad-name", "1")]).is_err());
    }

    #[test]
    fn ident_and_param_validation() {
        assert!(validate_ident("infra_draft_smoke").is_ok());
        assert!(validate_ident("_private_table_1").is_ok());
        assert!(validate_ident("1bad").is_err());
        assert!(validate_ident("a;drop").is_err());
        // 有意强制要求裸表名（禁止 db.table 形式；库名来自 ClickHouseConfig::database）。
        assert!(validate_ident("db.table").is_err());
        assert!(validate_ident("analytics.observations").is_err());
        assert!(validate_ident("").is_err());
        assert!(validate_ident(&"a".repeat(MAX_IDENT_LEN + 1)).is_err());
        assert!(validate_params(&[("id", "1")]).is_ok());
        assert!(validate_params(&[("1id", "1")]).is_err());
        assert!(validate_params(&[("", "1")]).is_err());
    }

    #[test]
    fn http_settings_allowlist_and_control_char_validation() {
        let config = local_config(4);
        let allowed = BTreeMap::from([
            (
                "max_partitions_per_insert_block".to_owned(),
                "256".to_owned(),
            ),
            ("wait_end_of_query".to_owned(), "1".to_owned()),
            ("async_insert".to_owned(), "1".to_owned()),
            ("wait_for_async_insert".to_owned(), "1".to_owned()),
            ("max_execution_time".to_owned(), "30".to_owned()),
            ("readonly".to_owned(), "1".to_owned()),
            (
                "output_format_json_quote_decimals".to_owned(),
                "1".to_owned(),
            ),
            ("decimal_check_overflow".to_owned(), "1".to_owned()),
        ]);
        let url = build_query_url_with_settings(&config, &[("id", "7")], &allowed)
            .expect("白名单 HTTP 设置必须通过");
        assert!(url.contains("database=default"));
        assert!(url.contains("param_id=7"));
        assert!(url.contains("max_partitions_per_insert_block=256"));
        assert!(url.contains("wait_end_of_query=1"));
        assert!(url.contains("async_insert=1"));
        assert!(url.contains("wait_for_async_insert=1"));
        assert!(url.contains("max_execution_time=30"));
        assert!(url.contains("readonly=1"));
        assert!(url.contains("output_format_json_quote_decimals=1"));
        assert!(url.contains("decimal_check_overflow=1"));

        for bad_key in [
            "allow_experimental_analyzer",
            "database",
            "user",
            "password",
            "query",
            "",
            "readonly\n",
        ] {
            let mut settings = BTreeMap::new();
            settings.insert(bad_key.to_owned(), "1".to_owned());
            let err = build_query_url_with_settings(&config, &[], &settings)
                .expect_err("非白名单设置键必须拒绝");
            assert!(
                matches!(err, ClickHouseError::Invalid(_)),
                "key={bad_key:?}"
            );
        }

        for bad_val in ["", "1\n", "1\r\n", "1\0", "1\t"] {
            let mut settings = BTreeMap::new();
            settings.insert("readonly".to_owned(), bad_val.to_owned());
            let err = build_query_url_with_settings(&config, &[], &settings)
                .expect_err("空值或含控制字符的设置值必须拒绝");
            assert!(
                matches!(err, ClickHouseError::Invalid(_)),
                "val={bad_val:?}"
            );
        }
    }

    #[test]
    fn http_settings_enforces_decimal_overflow_and_quote_decimals_values() {
        let config = local_config(4);

        // decimal_check_overflow 仅允许 "1" 或 "true"
        for ok_val in ["1", "true"] {
            let settings =
                BTreeMap::from([("decimal_check_overflow".to_owned(), ok_val.to_owned())]);
            let url = build_query_url_with_settings(&config, &[], &settings)
                .expect("合法 decimal_check_overflow 必须通过");
            assert!(url.contains(&format!("decimal_check_overflow={ok_val}")));
        }
        for bad_val in ["0", "false", "FALSE", "TRUE", "yes", "2", " 1"] {
            let settings =
                BTreeMap::from([("decimal_check_overflow".to_owned(), bad_val.to_owned())]);
            let err = build_query_url_with_settings(&config, &[], &settings)
                .expect_err("禁止关闭或误配 decimal_check_overflow");
            assert!(
                matches!(err, ClickHouseError::Invalid(_)),
                "decimal_check_overflow={bad_val:?}: {err:?}"
            );
        }

        // output_format_json_quote_decimals 仅允许 "1" 或 "0"
        for ok_val in ["1", "0"] {
            let settings = BTreeMap::from([(
                "output_format_json_quote_decimals".to_owned(),
                ok_val.to_owned(),
            )]);
            let url = build_query_url_with_settings(&config, &[], &settings)
                .expect("合法 output_format_json_quote_decimals 必须通过");
            assert!(url.contains(&format!("output_format_json_quote_decimals={ok_val}")));
        }
        for bad_val in ["true", "false", "2", "yes", " 1"] {
            let settings = BTreeMap::from([(
                "output_format_json_quote_decimals".to_owned(),
                bad_val.to_owned(),
            )]);
            let err = build_query_url_with_settings(&config, &[], &settings)
                .expect_err("非法 output_format_json_quote_decimals 必须拒绝");
            assert!(
                matches!(err, ClickHouseError::Invalid(_)),
                "output_format_json_quote_decimals={bad_val:?}: {err:?}"
            );
        }
    }

    #[test]
    fn parse_json_each_row_preserves_high_precision_numbers_without_f64_degradation() {
        let exact_price = "12345678901234567890123456789.123456789012345678";
        let exact_u128 = "340282366920938463463374607431768211455";
        let line = format!(r#"{{"price":{exact_price},"qty":{exact_u128}}}"#);
        let rows = parse_json_each_row(&line).expect("arbitrary_precision JSON 解析必须成功");
        assert_eq!(rows.len(), 1);
        assert!(rows[0]["price"].is_number());
        assert_eq!(rows[0]["price"].to_string(), exact_price);
        assert_eq!(rows[0]["qty"].to_string(), exact_u128);

        let raw = crate::wire::RawNumericText::parse(&rows[0]["price"].to_string())
            .expect("高精度 JSON 数值应可无损进入 RawNumericText");
        assert_eq!(raw.as_str(), exact_price);
    }

    #[test]
    fn http_error_mapping_hides_response_body() {
        let secret = "SELECT private_column; payload=secret-value";
        let body = format!("Code: 60. DB::Exception: UNKNOWN_TABLE; {secret}");

        let missing = map_http_error(StatusCode::BAD_REQUEST, body.as_bytes());
        assert!(matches!(missing, ClickHouseError::Backend(_)));
        assert!(missing.to_string().contains("server_code=60"));
        assert!(
            !missing.to_string().contains(secret),
            "错误不得回显响应正文"
        );
        assert!(!missing.is_retryable());

        let conflict = map_http_error(StatusCode::BAD_REQUEST, b"Code: 57. DB::Exception: exists");
        assert!(!conflict.is_retryable());

        let unknown_db = map_http_error(StatusCode::BAD_REQUEST, b"Code: 81. DB::Exception");
        assert!(!unknown_db.is_retryable());
    }

    #[test]
    fn http_error_mapping_classifies_retryable_statuses() {
        let too_many = map_http_error(StatusCode::TOO_MANY_REQUESTS, b"");
        assert!(matches!(too_many, ClickHouseError::Unavailable(_)));
        assert!(too_many.is_retryable());

        let server_error = map_http_error(StatusCode::INTERNAL_SERVER_ERROR, b"boom");
        assert!(server_error.is_retryable());

        let unavailable = map_http_error(StatusCode::SERVICE_UNAVAILABLE, b"");
        assert!(unavailable.is_retryable());

        let server_timeout = map_http_error(StatusCode::BAD_REQUEST, b"Code: 159. DB::Exception");
        assert!(server_timeout.is_retryable());

        let unauthorized = map_http_error(StatusCode::UNAUTHORIZED, b"");
        assert!(!unauthorized.is_retryable());
        let forbidden = map_http_error(StatusCode::FORBIDDEN, b"denied");
        assert!(!forbidden.is_retryable());
    }

    #[test]
    fn server_code_parser_is_bounded_to_prefix() {
        assert_eq!(clickhouse_server_code(b"Code: 81. DB::Exception"), Some(81));
        assert_eq!(clickhouse_server_code(b"not a ClickHouse exception"), None);
        assert_eq!(clickhouse_server_code(&[0xff, 0xfe]), None);
        assert_eq!(clickhouse_server_code(b"Code: abc"), None);
    }

    #[test]
    fn batch_read_options_default_and_builders() {
        let options = BatchReadOptions::default();
        assert_eq!(options.page_size, 1000);
        assert_eq!(options.max_pages, 0);

        let tuned = BatchReadOptions::default().page_size(50).max_pages(3);
        assert_eq!(tuned.page_size, 50);
        assert_eq!(tuned.max_pages, 3);
    }

    #[test]
    fn output_format_maps_to_clickhouse_names() {
        assert_eq!(OutputFormat::default(), OutputFormat::TabSeparated);
        assert_eq!(OutputFormat::TabSeparated.as_str(), "TabSeparated");
        assert_eq!(OutputFormat::JsonEachRow.as_str(), "JSONEachRow");
        assert_eq!(
            OutputFormat::JsonCompactEachRowWithNames.as_str(),
            "JSONCompactEachRowWithNames"
        );
        assert_eq!(OutputFormat::Csv.as_str(), "CSV");
        assert_eq!(OutputFormat::CsvWithNames.as_str(), "CSVWithNames");
    }

    #[test]
    fn sql_with_format_normalizes_and_appends() {
        let sql = sql_with_format("  SELECT 1 ;  \n", OutputFormat::JsonEachRow)
            .expect("格式化 SQL 必须成功");
        assert_eq!(sql, "SELECT 1 FORMAT JSONEachRow");

        assert!(sql_with_format("   ;  ", OutputFormat::Csv).is_err());
        assert!(sql_with_format("", OutputFormat::TabSeparated).is_err());
    }

    #[test]
    fn normalize_page_sql_rejects_conflicting_clauses() {
        assert_eq!(
            normalize_page_sql("SELECT id FROM t ORDER BY id").expect("合法分页 SQL"),
            "SELECT id FROM t ORDER BY id"
        );
        for bad in [
            "SELECT id FROM t LIMIT 5",
            "SELECT id FROM t OFFSET 3",
            "SELECT id FROM t FORMAT JSONEachRow",
            "SELECT id FROM t limit 5",
        ] {
            assert!(normalize_page_sql(bad).is_err(), "冲突子句必须拒绝: {bad}");
        }
    }

    #[test]
    fn parse_json_each_row_skips_blank_and_rejects_bad_line() {
        let rows = parse_json_each_row("{\"a\":1}\n\n{\"b\":2}\n").expect("解析必须成功");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["a"], serde_json::json!(1));

        let error = parse_json_each_row("{\"a\":1}\nnot-json\n").expect_err("坏行必须失败");
        assert!(matches!(error, ClickHouseError::Serialization(_)));
        assert!(!error.to_string().contains("not-json"));
        assert_eq!(
            parse_json_each_row("").expect("空文本"),
            Vec::<Value>::new()
        );
    }

    #[test]
    fn encode_rows_rejects_non_object() {
        let error = encode_rows(&[serde_json::json!(["not", "an", "object"])])
            .expect_err("非 object 行必须拒绝");
        assert!(matches!(error, ClickHouseError::Serialization(_)));

        let encoded = encode_rows(&[serde_json::json!({ "a": 1 }), serde_json::json!({ "b": 2 })])
            .expect("object 行应可序列化");
        assert_eq!(encoded.len(), 2);
        assert_eq!(join_lines(&encoded), "{\"a\":1}\n{\"b\":2}\n");
    }

    #[test]
    fn mtls_reads_reject_missing_files_without_echoing_contents() {
        let config = ClickHouseConfig::builder()
            .tls_client_cert_file("/nonexistent/cert.pem")
            .tls_client_key_file("/nonexistent/key.pem")
            .build()
            .expect("配置有效");
        let error = build_http_client(&config).expect_err("缺失证书必须失败");
        assert!(error.to_string().contains("客户端证书"));
        assert!(!error.is_retryable());

        let ca_config = ClickHouseConfig::builder()
            .tls(true)
            .tls_ca_file("/nonexistent/ca.pem")
            .build()
            .expect("配置有效");
        let error = build_http_client(&ca_config).expect_err("缺失 CA 必须失败");
        assert!(error.to_string().contains("TLS CA"));
    }

    #[test]
    fn client_new_is_synchronous_and_rejects_zero_permits_config() {
        let client = ClickHouseClient::new(local_config(1)).expect("同步构造必须成功");
        assert!(!client.is_closed());
        assert_eq!(client.stats().total, 1);
        assert_eq!(client.stats().open, 1);
        assert_eq!(client.stats().in_flight, 0);
        assert_eq!(client.stats().waiters, 0);
        assert_eq!(client.stats().ok, 0);
        assert_eq!(client.stats().error, 0);
        assert_eq!(client.config().host, "127.0.0.1");

        let mut invalid = local_config(1);
        invalid.max_in_flight = 0;
        assert!(ClickHouseClient::new(invalid).is_err());
    }

    #[tokio::test]
    async fn closed_client_rejects_requests_and_stats_flip() {
        let client = ClickHouseClient::new(local_config(2)).expect("构造");
        client.close().await.expect("关闭");
        assert!(client.is_closed());
        assert!(client.stats().closed);
        assert_eq!(client.stats().open, 0);

        let error = client
            .execute("SELECT 1")
            .await
            .expect_err("关闭后必须拒绝");
        assert!(matches!(error, ClickHouseError::Closed(_)));
        assert!(!error.is_retryable());
    }

    #[tokio::test]
    async fn insert_batch_validates_ident_and_size_before_network() {
        let client = ClickHouseClient::new(local_config(1)).expect("构造");

        let error = client
            .insert_batch(
                "1bad",
                &[serde_json::json!({ "a": 1 })],
                BatchInsertOptions::default(),
            )
            .await
            .expect_err("非法表名必须拒绝");
        assert!(matches!(error, ClickHouseError::Invalid(_)));

        let rows = vec![serde_json::json!({ "a": 1 }); 3];
        let error = client
            .insert_batch(
                "valid_table",
                &rows,
                BatchInsertOptions::default().batch_size(2),
            )
            .await
            .expect_err("超过 batch_size 必须拒绝");
        assert!(matches!(error, ClickHouseError::Invalid(_)));

        // 拒绝 qualified table（db.table）及非法 settings（在网络请求之前短路）。
        let error = client
            .insert_json_each_row("db.valid_table", &[serde_json::json!({ "a": 1 })])
            .await
            .expect_err("db.table 必须拒绝");
        assert!(matches!(error, ClickHouseError::Invalid(_)));

        let error = client
            .insert_batch(
                "db.valid_table",
                &[serde_json::json!({ "a": 1 })],
                BatchInsertOptions::default(),
            )
            .await
            .expect_err("db.table 必须拒绝");
        assert!(matches!(error, ClickHouseError::Invalid(_)));

        let error = client
            .insert_batch(
                "valid_table",
                &[],
                BatchInsertOptions::default().with_http_setting("bad_setting", "1"),
            )
            .await
            .expect_err("非法 HTTP 设置必须拒绝");
        assert!(matches!(error, ClickHouseError::Invalid(_)));

        let error = client
            .execute_with_options(
                "SELECT 1",
                &QueryOptions::default().with_http_setting("readonly", "1\n"),
            )
            .await
            .expect_err("含控制字符设置值必须拒绝");
        assert!(matches!(error, ClickHouseError::Invalid(_)));

        let error = client
            .query_with_options(
                "SELECT 1",
                &[],
                &QueryOptions::default().with_http_setting("unknown_key", "1"),
            )
            .await
            .expect_err("非白名单设置键必须拒绝");
        assert!(matches!(error, ClickHouseError::Invalid(_)));

        // 空 rows 在发出任何请求之前短路返回。
        client
            .insert_batch("valid_table", &[], BatchInsertOptions::default())
            .await
            .expect("空 rows 必须成功");
        client
            .insert_json_each_row("valid_table", &[])
            .await
            .expect("空 rows 必须成功");
    }

    #[tokio::test]
    async fn unreachable_endpoint_maps_to_retryable_error() {
        let client = ClickHouseClient::new(local_config(1)).expect("构造");
        let error = client.ping().await.expect_err("127.0.0.1:1 必须失败");
        assert!(
            matches!(
                error,
                ClickHouseError::Connection(_) | ClickHouseError::Timeout(_)
            ),
            "error={error:?}"
        );
        assert!(error.is_retryable());
        // ping 走只读重试路径：1 次首发 + 3 次重试（默认 RetryConfig）= 4 次失败计数
        assert_eq!(client.stats().error, 4);
        assert_eq!(client.stats().ok, 0);
    }

    #[tokio::test]
    async fn health_check_reports_unhealthy_without_error() {
        let client = ClickHouseClient::new(local_config(1)).expect("构造");
        let health = client.health_check().await;
        assert!(!health.healthy);
        assert!(health.version.is_none());
    }
}
