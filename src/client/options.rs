//! `ClickHouse` 客户端与连接池的公开选项、输出格式与运行时快照类型。
//!
//! 从门面 `client.rs` 下沉，保持主模块生产段精简（`MR-STRUCT-007`）；
//! 全部类型均由父模块 `client` 原样再导出，不改变 crate 公开 API。

use std::collections::BTreeMap;

/// 批量插入选项。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchInsertOptions {
    /// 每个 HTTP 请求最大行数（0 会被抬升为 1）。
    pub max_rows_per_chunk: usize,
    /// 每个 HTTP 请求最大字节数（0 表示不限制；单行超限时仍单独成块）。
    pub max_bytes_per_chunk: usize,
    /// 单次 [`super::ClickHousePool::insert_batch`] 允许的最大总行数（0 表示不限制）。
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
