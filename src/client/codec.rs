//! `ClickHouse` 客户端公开纯函数工具：响应解析、分块计算与查询 URL 构造。
//!
//! 从门面 `client.rs` 下沉，保持主模块生产段精简（`MR-STRUCT-007`）；
//! 全部函数均由父模块 `client` 原样再导出，不改变 crate 公开 API。

use std::collections::BTreeMap;

use serde_json::Value;

use super::transport::{build_url, validate_params};
use crate::config::ClickHouseConfig;
use crate::error::{ClickHouseError, ClickHouseResult};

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
