//! [`Inner`] 的批量写入与分页读取实现。
//!
//! 从门面 `client.rs` 下沉，收敛 `ClickHouseClient` 与 `ClickHousePool` 共享的
//! `JSONEachRow` 分块写入与 `LIMIT/OFFSET` 分页读取逻辑，避免在 `impl_connection_api!`
//! 宏中按类型重复展开并控制门面生产段行数（`MR-STRUCT-007`）。

use std::collections::BTreeMap;
use std::future::Future;

use serde_json::Value;

use super::codec::{chunk_ranges, parse_tab_separated_rows};
use super::options::{BatchInsertOptions, BatchReadOptions};
use super::transport::{
    encode_rows, join_lines, normalize_page_sql, split_by_bytes, validate_http_settings,
    validate_ident,
};
use super::Inner;
use crate::error::{ClickHouseError, ClickHouseResult};

impl Inner {
    pub(super) async fn insert_json_each_row(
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
            .post_query(&sql, Some(body.as_str()), &[], &empty)
            .await?;
        Ok(())
    }

    pub(super) async fn insert_batch(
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
                    .post_query(&sql, Some(body.as_str()), &[], &options.http_settings)
                    .await?;
            }
        }
        Ok(())
    }

    /// 分页读的共享实现：`params` 已校验，`f` 逐页接收解析后的行。
    pub(super) async fn for_each_page<F, Fut>(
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
            let text = self.post_query_read(&page_sql, params, &empty).await?;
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
}
