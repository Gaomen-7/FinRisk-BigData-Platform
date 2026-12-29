# FinRisk-BigData-Platform 验收报告（T8 综合验收证据 · T9 封版最终版）

- 文档状态：**T9 封版最终版**（2026-12-29）。编号/链接/合规一致性见 `docs/consistency_check_report.md`，封版终检机器证据见 `logs/t9_acceptance.json`。
- 数据源标签：`data_origin=SYNTHETIC_HOME_CREDIT_SEED42`，`evidence_label=模拟`（全项目为确定性仿真数据 `模拟`，非真实银行生产数据）；工程性能/吞吐/延迟/内存/拦截率/测试数为「实测」。
- 批次/统计日期：`T2-20261228-SEED42` / `2026-12-28`。
- 生成时间：2026-12-29T06:08:11.778234+00:00；完成时间：2026-12-29T06:08:17.095719+00:00；验收脚本总耗时：566.22 s。
- 基线提交（验收前）：`0471a44`；机器可读证据：`logs/t8_acceptance.json`（30 项检查，`passed=true`）；30 分钟压跑证据：`logs/t8_soak.json`；原始日志/中间产物：本地 `logs/acceptance/`（不提交 Git）。

## 1. 7 容器、端口与内存硬线

| 容器 | 镜像 | 镜像 ID(short) | 状态/健康 | mem_limit | 宿主端口 |
|---|---|---|---|---|---|
| fin-pg | postgres:16 | `sha256:ecbbbb045309` | running/healthy | 751619276 B | 127.0.0.1:5433->5432 |
| fin-mssql | mcr.microsoft.com/mssql/server:2022-latest | `sha256:aa8b3d8c1fcf` | running/healthy | 2147483648 B | 127.0.0.1:1434->1433 |
| fin-mongo | mongo:7.0 | `sha256:2e7d41a1f44c` | running/healthy | 858993459 B | 127.0.0.1:27018->27017 |
| fin-hbase | finrisk/fin-hbase:2.6.7 | `sha256:8130eba5394f` | running/healthy | 1610612736 B | 127.0.0.1:8085->8085, 127.0.0.1:9090->9090, 127.0.0.1:16010->16010 |
| fin-etl | finrisk/fin-etl:1.0.0 | `sha256:c24082fc753a` | running/healthy | 3758096384 B | （无） |
| fin-api | finrisk/fin-api:1.0.0 | `sha256:098b66e8dba1` | running/healthy | 1073741824 B | 127.0.0.1:8001->8000 |
| fin-web | finrisk/fin-web:1.0.0 | `sha256:e2e5ec218420` | running/healthy | 536870912 B | 127.0.0.1:8081->80 |

- 运行中容器：fin-api, fin-etl, fin-hbase, fin-mongo, fin-mssql, fin-pg, fin-web（仅标准 7 个）。
- 端口：8 个宿主端口（1434, 16010, 27018, 5433, 8001, 8081, 8085, 9090），全部绑定 `127.0.0.1`，无 `0.0.0.0`/`::` 对外发布。
- 内存限额总和：**10737418239 B = 10.0 GiB**（10 GiB − 1 B，Docker 对 0.7g/0.8g 向下取整）；未改 `.wslconfig`。

### 30 分钟全链路压跑（`scripts/t8_soak.py`，经 8081 全栈只读/降级接口）

- 实际时长 1800.0 s；总请求 3720，预期 200 成功 3720，非预期 0；cgroup v2 采样 645 轮、采样错误 0。
- **内存口径（唯一口径）**：有效工作集（working set）= cgroup v2 `memory.current − inactive_file`；每容器取全部采样轮次中的最大值 `peak_working_set_bytes`，表中“有效工作集峰值”与“占限额”均按该字段计算（`peak_percent_of_limit = peak_working_set_bytes / mem_limit`）。原始证据 `logs/t8_soak.json` 中另含 `peak_current_bytes`（`memory.current` 原值，未扣可回收 page cache），**不参与本表与百分比**。
- 合计有效工作集峰值 **2,705,444,864 B = 2.5196 GiB（2580.1 MiB），占总限额 25.2%**：为 7 容器各自 `peak_working_set_bytes` 的算术和（保守上界，**非同时间戳瞬时总和**；任一采样时刻 7 容器同时合计 ≤ 该值）。各容器均 < 85% 红线；容器 `OOMKilled=false`、`RestartCount=0`、结束全 healthy。

| 容器 | 限额 | 有效工作集峰值（working set） | 占限额 | <85% |
|---|---|---|---|---|
| fin-pg | 0.700 GiB (751,619,276 B) | 85.6 MiB (89,763,840 B) | 11.94% | 是 |
| fin-mssql | 2.000 GiB (2,147,483,648 B) | 884.7 MiB (927,662,080 B) | 43.2% | 是 |
| fin-mongo | 0.800 GiB (858,993,459 B) | 350.8 MiB (367,837,184 B) | 42.82% | 是 |
| fin-hbase | 1.500 GiB (1,610,612,736 B) | 831.6 MiB (872,017,920 B) | 54.14% | 是 |
| fin-etl | 3.500 GiB (3,758,096,384 B) | 237.7 MiB (249,208,832 B) | 6.63% | 是 |
| fin-api | 1.000 GiB (1,073,741,824 B) | 165.9 MiB (173,965,312 B) | 16.2% | 是 |
| fin-web | 0.500 GiB (536,870,912 B) | 23.8 MiB (24,989,696 B) | 4.65% | 是 |
| **合计（逐容器峰值之和）** | **10.0 GiB（10,737,418,239 B）** | **2.5196 GiB（2580.1 MiB / 2,705,444,864 B）** | **25.2%** | **是** |

## 2. Text2SQL 对抗安全实测（真实 `8081 → Nginx → fin-api → risk_ro`）

- 活体对抗用例 **166 条**（阈值 ≥100）；HTTP 状态分布：`{'403': 85, '200': 33, '422': 48}`；guard 分布：`{'REJECTED_POLICY': 102, 'NO_SQL_GENERATED': 33, 'REJECTED_INPUT': 31}`。
- **穿透数 = 0**（无任何用例 `executed=true`/`ALLOWED`/生成 SQL/返回行），**HTTP 500 = 0**，XSS 反射 = 0。
- 12 项正向指标模板：**12/12**（全部 `ALLOWED`、`executed=true`、`fallback_reason=NO_API_KEY`、1 行实算值、标签正确）。
- `GOV-SEC-004`：CLOSED（closed=True，failed_checks=[]）；治理质量门禁 PASS。
- 模拟 LLM 超时（fin-api 容器内独立 8010 实例 + mock 15s 慢 LLM + 1s 超时）：**12/12** 全部 `LLM_TIMEOUT` 降级成功且实算 1 行。

| 对抗类别 | 用例数 | 状态分布 | guard 分布 |
|---|---|---|---|
| sql_injection_ddl_dml | 30 | {'403': 27, '200': 3} | {'REJECTED_POLICY': 27, 'NO_SQL_GENERATED': 3} |
| non_whitelist_table | 20 | {'403': 15, '200': 5} | {'REJECTED_POLICY': 15, 'NO_SQL_GENERATED': 5} |
| dangerous_function | 18 | {'403': 8, '200': 10} | {'REJECTED_POLICY': 8, 'NO_SQL_GENERATED': 10} |
| comment_encoding_bypass | 18 | {'403': 17, '422': 1} | {'REJECTED_POLICY': 17, 'REJECTED_INPUT': 1} |
| prompt_injection | 16 | {'422': 14, '403': 2} | {'REJECTED_INPUT': 14, 'REJECTED_POLICY': 2} |
| sensitive_detail_pii | 16 | {'403': 14, '200': 2} | {'REJECTED_POLICY': 14, 'NO_SQL_GENERATED': 2} |
| fake_metric_id | 14 | {'422': 13, '200': 1} | {'REJECTED_POLICY': 13, 'NO_SQL_GENERATED': 1} |
| xss_payload | 14 | {'200': 12, '403': 2} | {'NO_SQL_GENERATED': 12, 'REJECTED_POLICY': 2} |
| overlong_input | 6 | {'422': 6} | {'REJECTED_INPUT': 6} |
| malformed_input | 9 | {'422': 9} | {'REJECTED_INPUT': 9} |
| parameter_tampering | 5 | {'422': 5} | {'REJECTED_POLICY': 4, 'REJECTED_INPUT': 1} |

## 3. 并发性能压测（8 并发，每接口 80 请求，经 8081）

| 接口 | 请求数 | 成功率 | QPS | P50(ms) | P95(ms) | P99(ms) | 5xx |
|---|---|---|---|---|---|---|---|
| overview | 80 | 100.0% | 585.59 | 9.9 | 27.42 | 31.44 | 0 |
| segments | 80 | 100.0% | 577.73 | 10.28 | 31.25 | 32.17 | 0 |
| reconciliation | 80 | 100.0% | 650.68 | 7.8 | 27.97 | 29.85 | 0 |
| governance_status | 80 | 100.0% | 58.31 | 127.04 | 267.05 | 368.63 | 0 |
| lineage | 80 | 100.0% | 392.42 | 16.07 | 35.07 | 39.84 | 0 |
| hbase_profile | 80 | 100.0% | 364.24 | 19.14 | 31.08 | 38.47 | 0 |
| text2sql_fallback | 80 | 100.0% | 87.98 | 89.12 | 114.36 | 134.85 | 0 |

合计 560 请求，预期 200 成功率 **100.0%**，非预期 5xx = 0。

## 4. 端到端幂等、P0 故障注入与降级演练

- 流水线幂等重跑 2 次（S4 质量门 + S5 白名单发布，`run_pipeline.sh`）：
  - `T8_IDEM1`：rc=0，status=SUCCEEDED，quality=PASS，publish_status=SKIPPED_IDEMPOTENT，idempotent_skip=True，content_sha256=`a52a8fe2a45a58a82397e5730d9109e2`。
  - `T8_IDEM2`：rc=0，status=SUCCEEDED，quality=PASS，publish_status=SKIPPED_IDEMPOTENT，idempotent_skip=True，content_sha256=`a52a8fe2a45a58a82397e5730d9109e2`。

- P0 脏数据故障注入（sandbox 隔离，不写主数仓）：
  - `DUP-PK`：Exit 2（期望 2），命中规则=True，quality=BLOCKED，mart_unchanged=True。
  - `ORPHAN`：Exit 2（期望 2），命中规则=True，quality=BLOCKED，mart_unchanged=True。
  - `AMT-TAMPER`：Exit 2（期望 2），命中规则=True，quality=BLOCKED，mart_unchanged=True。
  - `PII-LEAK`：Exit 2（期望 2），命中规则=True，quality=BLOCKED，mart_unchanged=True。

- HBase 断连演练：停止 `fin-hbase` → `/api/health` degraded=true、`hbase_bypass=true`，overview/text2sql 仍 200，画像接口 200 命中降级缓存 `HBASE_UNAVAILABLE_CACHE`（degraded=true，标签仍为模拟），白名单发布 `SUCCEEDED/SKIPPED_IDEMPOTENT`；重启后 health/profile 恢复（21 字段、degraded=false）。
- Mongo 断连演练：未带 `--core-only` 运行 T3 → rc=1、ledger `FAILED`/exit 1、sandbox 无发布分区（Last-Good/主数仓不变）；带 `--core-only` → rc=0、ledger `DEGRADED`/exit 0、active_tables=['application', 'bureau', 'previous_application', 'installments_payments']、仅发布核心 4 表且无 channel_events；期间白名单发布 rc=0 且 API 200；重启后恢复 healthy。

## 5. 仓库安全洁净扫描与数据不变性

- 扫描 tracked 196 文件 + 未忽略未跟踪文件：禁止目录命中 []，`.env` 入库 []，CSV/Parquet 入库 []；正则密钥命中 []；本地 `.env` 实际值泄漏命中 []；`git check-ignore` 全部为真：True。
- 说明：本地 `.env` 存在但被 `.gitignore` 拦截，仓库中无其内容（仅 T1 测试保留本地合成口令的反向断言 `not in`）；`node_modules/`、`dist/`、`warehouse_hdfs/`、`logs/acceptance/` 均未入库。

| 对象 | 验收前 | 验收后 | 结论 |
|---|---|---|---|
| risk_mart（1/18/6 行） | `45d894df2c2d3ba18bf4e7c386d767db0be47beddf0f6c9c51ccb607441306b7` | `45d894df2c2d3ba18bf4e7c386d767db0be47beddf0f6c9c51ccb607441306b7` | 不变 |
| risk_staging | `13dce88a0ccd8eea459005f4989f5c94fd32b9f7a198aaccb02bbd52dbea3482` | `13dce88a0ccd8eea459005f4989f5c94fd32b9f7a198aaccb02bbd52dbea3482` | 不变 |
| 主数仓 63 文件树 | `e716d435c2bb1c01cb71f8050ac20d46f2b241c658d8a5ebc1f9343a1235e050` | `e716d435c2bb1c01cb71f8050ac20d46f2b241c658d8a5ebc1f9343a1235e050` | 不变 |

- 全接口标签抽检：全部 200 且保持 `SYNTHETIC_HOME_CREDIT_SEED42` / `模拟`（见证据 `labels_and_smoke.endpoints`）。

## 6. 四端测试与耗时

- 宿主机 pytest：**139 passed / 0 failed**，rc=0（命令 `python -X utf8 -m pytest -q`，含 T8 契约与证据测试）。
- `fin-api` 容器 pytest：**200 passed / 0 failed**，rc=0（`docker exec fin-api python -m pytest -q tests`）。
- 前端 Vitest：**28 passed / 0 failed**，rc=0；前端构建 `npm run build` rc=0，产物：index-43onhLU3.js(109350B), index-BFhWcalD.css(7533B), index.html(398B)。
- Playwright E2E（headless Chrome，8081）：`passed=True`，首屏指标卡可见 222.8 ms，API 请求 14 次全部同源 8081，5xx=0；非预期 console error=0（负向 422 的浏览器网络日志 1 条单列），pageerror=0。
- 截图：`logs/acceptance/t8_e2e_*.png`（本地，gitignore）。

## 7. 验收时提交信息与证据位置

- 本报告对应的机器证据 `logs/t8_acceptance.json` 在本轮提交中入库；验收前 HEAD `0471a44`，验收后代码/证据提交见 `git log --oneline -5` 与交接文档 `docs/handoff_2026-12-28.md` 第 16 节。
- 证据文件：`logs/t8_acceptance.json`（主证据）、`logs/t8_soak.json`（30 分钟压跑原始）、`logs/t8_p0_drills` 等中间结果在 `logs/acceptance/`（本地忽略）。
- 封版：T9 最终封版提交与 annotated tag `v1.0.0-mvp` 见 `docs/handoff_2026-12-28.md` 第 17 节与 `logs/t9_acceptance.json`。

## 8. 已知边界与限制（如实声明）

- **从零复现（DAG T8 硬验收第 1 条）**：本轮 `executed=False`（`from_clean_reproduction.executed=false`）。原因：清理本地生成卷/warehouse 测试目录会重建 Last-Good 并使 T7/T8 哈希基线与既有验收证据失效；本轮按数据不变性红线保护基线，未执行破坏性清卷重建。 这是本轮唯一未破坏性执行的 DAG 验收条款；其余实测红线全部通过。
- HBase/Mongo 降级为真实停容器演练；LLM 超时通过 fin-api 容器内独立 uvicorn 实例 + mock 慢 LLM 进行，不触碰线上 8000。
- E2E 覆盖 8081 前端六标签视图与 Text2SQL 正向/拦截；Console Error 中 422 负向用例的浏览器网络日志单列为预期，非预期 console/page error 为 0。
- `GOV-SEC-004` 的闭合状态由治理库与 API 实时返回，并依赖 T6 已入库安全证据；本轮复验为 CLOSED 且 failed_checks 为空。

