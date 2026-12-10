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

mod batch;
mod codec;
mod inner;
mod options;
mod transport;

pub use codec::{
    build_query_url, build_query_url_with_settings, chunk_ranges, parse_json_each_row,
    parse_tab_separated_rows,
};
pub use options::{
    BatchInsertOptions, BatchReadOptions, ClickHouseHealth, ClickHousePoolStats, OutputFormat,
    QueryOptions,
};

use transport::{sql_with_format, validate_http_settings, validate_params};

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
                self.inner.insert_json_each_row(table, rows).await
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
                self.inner.insert_batch(table, rows, options).await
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
                self.inner.for_each_page(sql, &[], options, &mut f).await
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
                self.inner.for_each_page(sql, params, options, &mut f).await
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

#[cfg(test)]
mod tests;
