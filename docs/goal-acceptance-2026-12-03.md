# clickhousex goal.md Acceptance 验收记录（2026-12-03）

> 性质：`specs/repos/infra/clickhousex/goal.md`「Acceptance（本仓可验证）」13 条的逐项验收登记。
> 本记录不产生 GO、生产发布、package stable、Owner 采纳或合入权；不翻转规格根
> `STATUS.md` 的 `release_status` / `production_decision`。机器全绿不代替已登记的人审。

## 1 验收对象与基线

| 项 | 值 |
| --- | --- |
| 验收对象 | 规格根 `specs/repos/infra/clickhousex/goal.md` Acceptance 1–13 |
| 实现基线 | 本仓 `main` @ `0b36cbd`（2026-12-03 `git fetch` 核对，与 `origin/main` 一致） |
| 规格流水线 | 规格根 `state.json` run `2d9af181-0be7-4413-8e9c-3dfbc8334eb3`，phase 5 `VERIFIED`；`check-spec-pipeline-review.mjs` rc=0、findings=0 |
| 本轮实测 | crate 根目录 `cargo fmt --all -- --check`、`cargo clippy --all-targets -- -D warnings`、`cargo test --all-targets`、`benches/hot_path.rs`，全部退出码 0 |

## 2 逐项验收

| # | 验收项（goal.md 原文摘要） | 结论 | 证据 |
| ---: | --- | --- | --- |
| 1 | `cargo test -p clickhousex --all-targets` 绿 | 通过 | 本轮实测 `cargo test --all-targets`：101 passed / 0 failed；`live_clickhouse`、`e2e_clickhouse` 按设计 `#[ignore]`。goal 写法 `-p` 属 infra.rs workspace 旧语境，现为独立单 crate 仓 |
| 2 | 生产默认面 `ClickHousePool` / `ClickHouseClient` HTTP(S) | 通过 | `src/client.rs` 公开面；`tests/api_surface.rs` 4 项全过 |
| 3 | `FOUNDATIONX_CLICKHOUSEX_*` env 注入；`HTTP_PORT`/`PORT` 双设不同值 fail-closed | 通过 | `tests/config_env.rs::from_env_rejects_conflicting_port_variables`；`docs/标准.md` §2 |
| 4 | live 测试默认 `#[ignore]`，真凭据可绿 | 通过（文件名映射） | goal 写 `tests/live_smoke.rs`，现行文件为 `tests/live_clickhouse.rs`（`#[ignore]` 默认）。live 证据：规格根 `validation/live-single-node-2026-11-14.md`（TLS roundtrip ok）与 `validation/live-clickhousex.txt` |
| 5 | `benches/hot_path.rs` 有界，不挂死 `--all-targets` | 通过 | 本轮实测 bench 完成：iters=50000，total=83ms |
| 6 | Driver 不提供领域 scaffold；consumer 测试替身不回流 | 通过 | `docs/标准.md` §1 定位（零领域模型）；全部测试为通用原语，无领域表 |
| 7 | 远程 HTTP、CA/明文冲突、零 deadline 连接前 fail-closed | 通过 | `src/config/validate.rs` + `tests/ping_unreachable.rs` + `tests/sdd_spec.rs::assert_security_conventions` |
| 8 | HTTP 失败只暴露状态/数字错误码，不回显 SQL、payload、认证正文 | 通过 | `tests/config_env.rs::from_env_rejects_illegal_values_without_echoing_them` 等；`docs/标准.md` §3 |
| 9 | `insert_json_each_row` / `insert_batch` 表名与行结构校验先于网络；空 `rows` 短路 | 通过 | `tests/http_roundtrip.rs::insert_json_each_row_rejects_bad_input_before_network`、`insert_batch_*` 用例 |
| 10 | `max_in_flight` 背压等待在 `acquire_timeout` 后返回超时错误 | 通过 | `tests/http_roundtrip.rs::pool_connect_pings_and_reports_backpressure_limits`、`tests/close_drain.rs` 背压用例；`ClickHouseError::is_retryable` 分类矩阵见 `tests/pure_functions.rs` |
| 11 | 公共 API baseline 落盘 + `check-public-api.mjs --package clickhousex --require-tool` PASS | 通过（按现行口径） | goal 所指 `.agents/src/app/public-api.mjs` 为源工程历史路径，本工作区无此脚本。现行口径：特性 002 契约 `public-api-contract.md` clickhousex 节登记公开面清单，由 `tests/api_surface.rs` 与 `tests/e2e_clickhouse.rs::e2e_clickhouse_all_public_api`（live 轮已实测 ok）覆盖；阶段 3 已按 H14 永久 `NOT_APPLICABLE_BY_POLICY` 消解（规格根 `context/STAGE3-GATE.md`） |
| 12 | `scope-adjudication.md` Lead 决策 FINAL | 通过（按 Owner 裁定） | 原件缺失未迁入；Owner 裁定按 `gate.md` §6 书面裁定关闭，授权记录：规格根 `validation/authorization-2026-10-28-scope-narrowing.md`、`validation/authorization-2026-11-14-item16-owner-rulings.md` 第 1 条 |
| 13 | stable-guard workflow 迁移为现行 required marker + receipt | 不适用（Owner 裁定） | Owner 裁定 N/A：本仓托管于 GitHub、无 Codeup（`authorization-2026-11-14-item16-owner-rulings.md` 第 2 条） |

## 3 边界与不外推

- live 证据限**本机单节点**：自签 CA、无 mTLS、E2E over TLS 未跑（`tests/e2e_clickhouse.rs` 配置面断言明文 8123）。不得外推为集群、远程或生产级 live。
- `release_status` 维持 scoped `INTERNAL_PRODUCTION_RELEASED`（prod HTTPS `live_ping` + `insert_batch`）；`package stable` 永久 NO-GO（`publish=false`）；整仓 / 交易 `production_decision` 仍 NO-GO。
- AC4 的文件名映射（`live_smoke.rs` → `live_clickhouse.rs`）与 AC11 的工具口径为 goal.md 历史稿与现行仓况的差异，本记录只登记映射，不改写规格根冻结字节。
- 2026-10-09 发布基线 `H`（`5f69f523`）机器证据仍有效但所指时点早于当前 `main`；本记录以 `0b36cbd` 本轮实测为现状口径。

## 4 结论

13 条 Acceptance 全部闭合：11 项由本轮实测或现存测试/证据直接验收，2 项（AC12、AC13）按 Owner 书面裁定口径关闭，AC11 按特性 002 现行契约口径验收。

本记录是验收登记，不是合入批准；合入仍走本仓 PR review 流程。
