# clickhousex goal.md Acceptance 验收记录（2026-12-04）

> 性质：针对 GitLab MR !7 的产品验收复验记录，覆盖 `specs/repos/infra/clickhousex/goal.md`「Acceptance（本仓可验证）」13 条、`docs/标准.md` §5 及 `ed1f58c` / `490fcca` 增量变更。
> 本记录不产生 GO、生产发布、package stable、Owner 采纳或合入权；不延续基线 `H`（`5f69f523`）的 scoped `INTERNAL_PRODUCTION_RELEASED` 签署，不翻转规格根 `STATUS.md` 的 `release_status` / `production_decision`。机器全绿不代替已登记的人审。

## 1 验收对象与基线

| 项 | 值 |
| --- | --- |
| 验收对象 | `specs/repos/infra/clickhousex/goal.md` Acceptance 1–13 + `docs/标准.md` §5 |
| 实现基线 | `main` @ `dbecb9e778a2d8efd1e4683778c6a6b0521dbed8`（含 `ed1f58c` 批量读/分页与 `490fcca` TDD-PROBE 对齐；`Cargo.toml` 维持 `0.1.3`，`CHANGELOG.md` 处于 `[Unreleased]`） |
| 受测代码 | `9ba38b31f2332de1d96578834ea744ce06dfd493`。后续验收文档提交的实测 SHA 见覆盖率 JSON 与 GitLab MR !7。 |
| 规格流水线 | 元仓 `state.json` run `2d9af181-0be7-4413-8e9c-3dfbc8334eb3`，phase 5 `VERIFIED`；`check-spec-pipeline-review.mjs` 退出码 `0`、`findings=0` |
| 离线门禁实测 | 8 项通过，逐项命令和结果见 §6。 |
| Live / E2E 实测 | 本机单节点明文 HTTP `8123`：`live_clickhouse_roundtrip`（1 passed / 0 failed）；`e2e_clickhouse_all_public_api`（1 passed / 0 failed）；`verify-e2e-coverage.mjs`（exit `0`，`entries=161/161`，`fn_coverage=77/77`，`uncovered=[]`，`ok=true`） |

## 2 goal.md Acceptance 1–13 逐项验收

| # | 验收项（goal.md 原文摘要） | 结论 | 证据 |
| ---: | --- | --- | --- |
| 1 | `cargo test -p clickhousex --all-targets` 绿 | 通过 | 本轮实测 `cargo test --all-targets --locked --offline`：112 passed / 0 failed（`unit` 55、`aidd_boundary` 6、`api_surface` 4、`close_drain` 2、`config_env` 6、`http_roundtrip` 11、`ping_unreachable` 4、`pure_functions` 5、`sdd_spec` 5、`tdd_contracts` 14），`live_clickhouse` 与 `e2e_clickhouse` 按设计 `#[ignore]`；`cargo test --doc --locked --offline` 3 passed |
| 2 | 生产默认面 `ClickHousePool` / `ClickHouseClient` HTTP(S) | 通过 | `src/client.rs` 公开面；`tests/api_surface.rs` 4 passed；`e2e_clickhouse_all_public_api` 1 passed |
| 3 | `FOUNDATIONX_CLICKHOUSEX_*` env 注入；`HTTP_PORT`/`PORT` 双设不同值 fail-closed | 通过 | `tests/config_env.rs` 6 passed（含 `from_env_rejects_conflicting_port_variables`）；`docs/标准.md` §2 |
| 4 | live 测试默认 `#[ignore]`，真凭据可绿 | 通过（文件名映射 + 本机明文实测） | goal 写 `tests/live_smoke.rs`，现行文件为 `tests/live_clickhouse.rs`（默认 `#[ignore]`）。本轮对本机 HTTP `8123` 实测 `live_clickhouse_roundtrip` 1 passed（前次 TLS `8443` 实测见元仓 `validation/live-single-node-2026-11-14.md`；本轮未重跑 TLS，见 §4） |
| 5 | `benches/hot_path.rs` 有界，不挂死 `--all-targets` | 通过 | `cargo test --all-targets` 内运行 `hot_path`（50000 iters, 910.989994ms）；`cargo bench --bench hot_path -- --quick`（1000 iters, 313.801µs） |
| 6 | Driver 不提供领域 scaffold；consumer 测试替身不回流 | 通过 | `docs/标准.md` §1 定位（零领域模型）；全仓测试均为通用 HTTP/配置/分块原语 |
| 7 | 远程 HTTP、CA/明文冲突、零 deadline 连接前 fail-closed | 通过 | `src/config/validate.rs` + `tests/ping_unreachable.rs` 4 passed + `tests/sdd_spec.rs` 5 passed |
| 8 | HTTP 失败只暴露状态/数字错误码，不回显 SQL、payload、认证正文 | 通过 | `tests/config_env.rs`、`tests/http_roundtrip.rs::query_json_each_row_rejects_bad_line_without_leaking_body`、`docs/标准.md` §3 |
| 9 | `insert_json_each_row` / `insert_batch` 表名与行结构校验先于网络；空 `rows` 短路 | 通过 | `tests/http_roundtrip.rs::insert_json_each_row_rejects_bad_input_before_network` 等 `insert_batch_*` 用例 |
| 10 | `max_in_flight` 背压等待在 `acquire_timeout` 后返回超时错误 | 通过 | `tests/http_roundtrip.rs::pool_connect_pings_and_reports_backpressure_limits`、`tests/close_drain.rs` 2 passed、`tests/pure_functions.rs` 5 passed |
| 11 | 公共 API baseline 落盘 + `check-public-api.mjs` PASS | 通过（按特性 002 现行口径） | `goal.md` 所指 `.agents/src/app/public-api.mjs` 为源工程历史路径。现行口径：`specs/features/002-public-api-compliance-and-test-tiers/contracts/public-api-contract.md` 登记 14 项入口，由 `tests/tdd_contracts.rs`（14 passed）、`tests/api_surface.rs`（4 passed）及 `verify-e2e-coverage.mjs`（161/161 条目、`77/77` 公开函数实测覆盖）闭环；阶段 3 已按 H14 永久 `NOT_APPLICABLE_BY_POLICY` 消解 |
| 12 | `scope-adjudication.md` Lead 决策 FINAL | 通过（按 Owner 裁定） | 原件缺失未迁入；Owner 按 `gate.md` §6 书面裁定关闭（`validation/authorization-2026-10-28-scope-narrowing.md`、`validation/authorization-2026-11-14-item16-owner-rulings.md` 第 1 条） |
| 13 | stable-guard workflow 迁移为现行 required marker + receipt | 不适用（Owner 裁定） | Owner 裁定 N/A：本仓托管于 GitHub、无 Codeup（`authorization-2026-11-14-item16-owner-rulings.md` 第 2 条） |

## 3 `docs/标准.md` §5 与 `ed1f58c` / `490fcca` 增量验收

- **批量读与分页读（`ed1f58c`）**：
  - 公开类型与工具：`OutputFormat`、`BatchReadOptions`、`parse_json_each_row`（`tests/api_surface.rs`、`tests/http_roundtrip.rs`、单元测试均通过）。
  - 数据面方法：`query_with_format` / `query_with_format_and_params`、`query_json_each_row` / `query_json_each_row_with_params`、`for_each_page` / `for_each_page_with_params`（在 `tests/http_roundtrip.rs`、`tests/tdd_contracts.rs` 与真实 ClickHouse `tests/e2e_clickhouse.rs` 实测通过）。
  - 文档同步：本轮已同步 `docs/标准.md` §5、`docs/API.md` 读重试列表与 `README.md` 公开 API 表。
- **TDD-PROBE 对齐（`490fcca`）**：`tests/tdd_contracts.rs` 14 条点名用例全部通过，与 `public-api-contract.md` 14 项及 `E2E_MANIFEST` 161 条目一致。

## 4 本机单节点 Live / E2E 实测记录

- **对象与凭据**：本机 `clickhouse-server.service`（`active`，监听 `127.0.0.1:8123`），凭据经工作区根 `.config/clickhousex.env` 注入。
- **实测结果**：
  - `cargo test --test live_clickhouse -- --ignored --test-threads=1`：`live_clickhouse_roundtrip ... ok`（1 passed / 0 failed）。
  - `cargo test --test e2e_clickhouse -- --include-ignored --test-threads=1`：`e2e_clickhouse_all_public_api ... ok`（1 passed / 0 failed）。
  - `node /home/workspace/bytechainx/scripts/verify-e2e-coverage.mjs clickhousex --crate-dir "$PWD" --target-dir "$PWD/target/e2e-coverage" --json --evidence "$PWD/target/acceptance/e2e-coverage-clickhousex.json"`：退出 `0`。公开条目 161/161，`missing=[]`、`ghost=[]`、`duplicates=[]`。公开函数 77/77，`uncovered=[]`、`symbol_total=293`、`ok=true`。JSON 的 `head_sha` 登记实际执行提交，原始 LLVM JSON 位于 `target/e2e-coverage/e2e-coverage.json`。
- **本轮未覆盖面**：
  - `/etc/clickhouse-server/ssl/ca.crt` 对当前执行用户不可读，本轮未重跑 `8443` TLS `live_clickhouse_roundtrip`；
  - `tests/e2e_clickhouse.rs` 配置面断言固定为明文 `8123`，E2E over TLS 未覆盖；
  - 客户端 `timeout_ms` 慢查询 deadline 行为与集群/HA/mTLS-live 未纳入本轮实测。

## 5 边界与不外推

1. **版本口径**：按本次验收口径，`Cargo.toml` 维持 `0.1.3`，`CHANGELOG.md` 的 `[Unreleased]`（含 `ed1f58c` 公开 API 新增、`RetryConfig` 及 MSRV `1.85 -> 1.88`）尚未切版。
2. **合规评分与 v3 Harness 状态**：工作区 `scripts/check-compliance-score.mjs` 当前因名册 `market_data.rs` 缺目录/Cargo.toml 在前置校验退出码 `1`，且本机缺少 `/run/bytechainx-harness/control.sock`（`trusted_ci` 未就绪），故本轮**未取得** `--full` 评分与 002 机器 `publishable=true`。
3. **不外推结论**：本记录的实测仅用于核验候选 SHA 满足 `goal.md` 与 `docs/标准.md` 的离线门禁及本机单节点明文 HTTP live/E2E 要求；**不**授予仓库/交易 `GO`、**不**开启 `crates.io` / `package stable`（永久 OOS）、**不**自动延续 `H`（`5f69f523`）scoped `INTERNAL_PRODUCTION_RELEASED`（须 Owner 另行签署），亦**不**代替 PR 人审与合入权。

## 6 离线门禁与可见性

- 修复 `src/retry.rs` 的失效链接及公开文档指向私有项的链接，去掉 `src/lib.rs` 中 `ENV_HOST` 的冗余显式目标。
- `src/lib.rs` 启用 `#![deny(unreachable_pub)]`。仅 `retry.rs` 使用的 `MAX_RETRIES` 改为模块私有常量。
- 已核对 `tests/aidd_boundary.rs` 与批量读用例。非法 JSON 行与响应正文脱敏、冲突分页子句、页数上限和回调中止已有 `tests/http_roundtrip.rs` 用例。AIDD 人工签署栏留待复核者填写。

| 命令 | 退出码 | 关键输出 |
| --- | --- | --- |
| `cargo fmt --all -- --check` | `0` | 无格式差异 |
| `cargo clippy --all-targets --all-features --locked --offline -- -D warnings` | `0` | `Finished dev profile`，零警告 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --document-private-items --locked --offline` | `0` | `Generated …/target/doc/clickhousex/index.html`，零警告 |
| `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --locked --offline` | `0` | `Generated …/target/doc/clickhousex/index.html`，零警告 |
| `cargo +1.88 check --all-features --locked --offline` | `0` | `rustc 1.88.0 (6b00bc388 2025-06-23)`，`Finished dev profile` |
| `cargo test --all-targets --locked --offline` | `0` | 112 passed / 0 failed / 2 ignored |
| `cargo test --doc --locked --offline` | `0` | 3 passed / 0 failed |
| `cargo bench --bench hot_path -- --quick` | `0` | bench_clickhousex_hot_path: iters=1000 total=313.801µs per_iter=313ns |
| `cargo package --no-verify --locked --offline` | `0` | Packaged 36 files, 340.9KiB (93.0KiB compressed) |
| `cargo deny --offline check` | `0` | `advisories ok, bans ok, licenses ok, sources ok` |

打包提示 `pin-project-lite v0.2.17` 已被注册表撤回。本轮保留 `Cargo.lock`。

## 7 批量读 TDD-PROBE 红绿实测

从 §1 受测代码提交导出隔离副本至 `/var/tmp/bytechainx/clickhousex-mutation-20261204`。每次恢复原始 `src/client.rs`，只施加一处变异，再运行 `cargo test --test tdd_contracts --locked --offline`。

| 变异 | 目标失败用例 | 退出码及实测输出 |
| --- | --- | --- |
| M1：`query_with_format` 直接发送原始 SQL，省略 `FORMAT` | `query_with_format_appends_format_clause` | `101`，目标用例 `FAILED`。共享调用路径上的 `query_json_each_row_parses_lines` 同时失败。12 passed / 2 failed。 |
| M2：`query_json_each_row` 只解析首行 | `query_json_each_row_parses_lines` | `101`，目标用例 `FAILED`，行数实测 1、期望 2。13 passed / 1 failed。 |
| M3：`for_each_page` 每次把 OFFSET 加 1 | `for_each_page_walks_offsets_until_short_page` | `101`，目标用例 `FAILED`，第二页收到 `LIMIT 2 OFFSET 1`，期望 `LIMIT 2 OFFSET 2`。13 passed / 1 failed。 |

原 worktree 运行同一命令退出 `0`，14 passed / 0 failed。临时变异副本已清理。
