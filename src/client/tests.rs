//! `client` 模块单元测试：覆盖选项构造、编码分块、HTTP 设置白名单、错误映射与客户端生命周期。

use std::time::Duration;

use reqwest::StatusCode;

use super::transport::{
    build_http_client, clickhouse_server_code, encode_rows, join_lines, map_http_error,
    normalize_page_sql, split_by_bytes, sql_with_format, validate_ident, validate_params,
};
use super::*;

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
        let settings = BTreeMap::from([("decimal_check_overflow".to_owned(), ok_val.to_owned())]);
        let url = build_query_url_with_settings(&config, &[], &settings)
            .expect("合法 decimal_check_overflow 必须通过");
        assert!(url.contains(&format!("decimal_check_overflow={ok_val}")));
    }
    for bad_val in ["0", "false", "FALSE", "TRUE", "yes", "2", " 1"] {
        let settings = BTreeMap::from([("decimal_check_overflow".to_owned(), bad_val.to_owned())]);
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
