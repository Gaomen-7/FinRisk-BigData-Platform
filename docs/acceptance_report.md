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

## 9. v1.1.0-real 真实 Kaggle 数据源升级验收（2026-12-29）

> 本节为 `v1.1.0-real` 新增章节；第 1–8 节为 `v1.0.0-mvp` 历史封版证据，原样保留不动。机器证据总索引：`logs/v1_1_real_acceptance.json`。

### 9.1 口径、切片与降档披露

- 真实数据源：Kaggle **Home Credit Default Risk** 4 个核心 CSV（本地 `data/raw/home_credit/`，`.gitignore` 拦截，`git ls-files` 零原始数据）。原始 4 表合计 **17,299,554 行** / 1,464,241,729 B，SHA-256 与行数落盘于 `logs/v1_1_kaggle_manifest.json`。
- 强制 **`--core-only`** 纯核心 4 表路径：Home Credit 无 Mongo `channel_events`，本轮不混入任何仿真事件（`channel_events_included=false`，Mongo 装载 `NOT_APPLICABLE_CORE_ONLY`），合法产出 `data_origin=KAGGLE_HOME_CREDIT`、`evidence_label=实测`。
- 切片规则：`application_train.SK_ID_CURR` 升序确定性选前 N 条，子表按 `SK_ID_CURR ∈ S` 过滤，业务数值不做任何合成修改。首轮 N=100,000 在 T4 后内存采样发现 `fin-etl` 3.5 GiB（100%）、`fin-mssql` 1.997 GiB（99.85%）、`fin-hbase` 1.365 GiB（91%）超过 <85% 红线，按用户允许条款自动降档至 **N=50,000**（批次 **`KAGGLE-20261229-HC50K`**，统计日 `2026-12-29`，`SK_ID_CURR` 范围 100002–157876）。
- 切片结果：`application` 50,000 / `bureau` 238,223 / `previous_application` 229,287 / `installments_payments` 1,868,928，合计 **2,386,438 行**（205,639,856 B）。该值略低于 250 万名义下限约 4.5%，按真实数据如实披露，未补造行。

### 9.2 原始 CSV SHA-256 与 17 金额字段对账

| 原始文件 | 字节数 | 原始行数 | SHA-256 |
| --- | ---: | ---: | --- |
| `application_train.csv` | 166,133,370 | 307,511 | `52e96b895b1112e1c853f670e58372719c8441c5ed1c57ac2f7fad559d784f5f` |
| `bureau.csv` | 170,016,717 | 1,716,428 | `9d799143423f280720cf51c1bfbbab2a0422da8ff2763335bb30bf43155494f7` |
| `previous_application.csv` | 404,973,293 | 1,670,214 | `5046cd657ee04df2eaa6dc8308ae86be6b3b1763674a3f63574886a2f2896505` |
| `installments_payments.csv` | 723,118,349 | 13,605,401 | `428c2e2496e4d6d697ee8270e98497e5213c41be16d882eed1bc95b133726797` |

- T2 MSSQL 装载 `passed=true`、`elapsed_sec=94.22`，4 表装载行数 50,000 / 238,223 / 229,287 / 1,868,928，行差 0；17 个 `decimal128(18,2)` 金额字段输入和 = 库内和 = ODS 和，逐字段 `diff=0.00`（`logs/v1_1_t2_load.json`）。字段级金额合计：`application` AMT_CREDIT 29,984,773,176.00、AMT_ANNUITY 1,355,330,808.00、AMT_INCOME_TOTAL 8,538,276,258.33、AMT_GOODS_PRICE 26,932,203,463.50；`bureau` AMT_CREDIT_SUM 84,233,376,068.82、AMT_CREDIT_SUM_DEBT 27,710,466,533.66、AMT_CREDIT_SUM_LIMIT 1,023,710,793.52、AMT_CREDIT_SUM_OVERDUE 11,038,277.55、AMT_CREDIT_MAX_OVERDUE 294,573,500.51、AMT_ANNUITY 1,130,632,986.34；`previous_application` AMT_ANNUITY 2,846,199,777.20、AMT_APPLICATION 40,314,603,941.66、AMT_CREDIT 45,143,364,479.52、AMT_DOWN_PAYMENT 720,694,373.10、AMT_GOODS_PRICE 40,316,921,441.66；`installments_payments` AMT_INSTALMENT 31,770,731,800.14、AMT_PAYMENT 32,014,149,321.02。
- 真实缺失/孤儿/冲突治理：NULL 原样保留不插补（`application` 67 个可空列有缺失，如 AMT_ANNUITY=1、AMT_GOODS_PRICE=38、EXT_SOURCE_1=28,173；`bureau` 7 列、`previous_application` 15 列、`installments_payments` 2 列各 435 行）；`installments_payments` 存在真实孤儿 **167,455 行 / 5,285 distinct SK_ID_PREV** 不在 `previous_application`，保留并在 landing manifest 声明为 `GOV-CON-001` 真实例外；真实自然键冲突额外 **90,812 行 / 89,000 组**，ODS 原样保留、DWD `xxhash64` 全行 tie-break 确定性去重去除 90,812 行保留 **1,778,116** 行；`AMT_INSTALMENT <= 0` 9 行按真实值保留并声明给 `GOV-ACC-002`。

### 9.3 全链路耗时、幂等、质量与 HBase

- **SeaTunnel 3.1.0 Zeta（`--core-only`）**：RUN1 141.37 s / RUN2 142.51 s，均 `passed=true`、4 表 ODS 行数 `50000 / 238223 / 229287 / 1868928` 与 17 金额列一致；Calcite `MASK_HASH('finrisk-hash-v1:' || SK_ID)` 后 `mask_format_bad_rows=0`、`plaintext_sample_leak_count=0`，0 明文泄漏；RUN1=RUN2 排序行级逻辑哈希：application `3d423686ac5f9d66fd4a7abdcd3469a9419676f3cea98917a8b8e14e45fd377e`、bureau `47bc98e9b65c27da2fd14751d6a90f0eb048dbb7c253044ba75f16ebce434700`、previous `aa74ee5971c3d667440ef3666b952139c0ce6491500a9fde9e2dcdebc9e69d4c`、installments `1275a9030947ac6e7fcfc6c276a8ca95518b3087ea645306248697f0977ba716`（`logs/v1_1_t3_run1.json`、`logs/v1_1_t3_run2.json`）。
- **PySpark 四层建模与 HBase**：`run_t4_pipeline.py` 总耗时 **149.28 s**（DWD 94.81 s、ADS 18.10 s、staging 24 行、HBase 36.06 s）；4 表预聚合防扇出；独立 Python `Decimal` 复算 12 指标零误差（`logs/v1_1_t4_reference.json`）；HBase 写入 **50,000** 行、16 桶加盐分布 2,982–3,236/桶、上传 `ok=50000, failed=0`（`logs/v1_1_t4_pipeline.json`）。200 客 21 字段抽检 `mismatch_fields_total=0`、`labels_ok=true`；500 客点查延迟 min 0.738 / P50 **1.728** / P95 **2.681** / P99 **3.201** / max 4.673 / mean 1.777 ms，HTTP 失败 0、标签不一致 0（`logs/v1_1_hbase_verify.json`、`logs/v1_1_hbase_latency.json`）。
- **治理门禁与原子发布**：24/24 PASS（P0 23/23、P1 1/1），首发 `SUCCEEDED` 写入 24 行（1/17/6，`content_sha256=b876742d8bbbb6ddb3801534e746612c`），标签 `KAGGLE_HOME_CREDIT` / `实测`；同批次重放 `SKIPPED_IDEMPOTENT`、`idempotent_skip=true`（`logs/v1_1_t5_gate_pipeline.json`、`logs/v1_1_t5_gate_replay.json`）。

### 9.4 真实源 12 项业务指标（「实测」，独立复算零误差）

| 指标 | 实测值 | 指标 | 实测值 |
| --- | ---: | --- | ---: |
| METRIC-001 `apply_cnt` / `default_cnt` / `default_rate` | 50,000 / 4,026 / **0.08052000** | METRIC-002 `avg_credit_amt` | **599,695.4635** |
| METRIC-003 `cash_loan_rate` | **0.90554000** | METRIC-004 `annuity_income_ratio` | **0.15873923** |
| METRIC-005 `bureau_active_per_client` | **1.764100** | METRIC-006 `bureau_overdue_client_rate` | **0.01204173** |
| METRIC-007 `instalment_dpd_pos_rate` | **0.06397333** | METRIC-008 `instalment_dpd30_rate` | **0.00236374** |
| METRIC-009 `prev_refuse_rate` | **0.17353797** | METRIC-010 DWS 分群桶数 | **17 桶**（mismatch=0） |
| METRIC-011 `recon_diff_rate` | **0.00000000**（6/6 PASS） | METRIC-012 `ads_recon_check_d` 行数 | **6 行**（mismatch=0） |

### 9.5 v1.1.0-real 7 容器内存峰值（统一口径：working set）

- 口径：working set = cgroup v2 `memory.current − inactive_file`；每容器取 256 轮（1.5 s 间隔，`2026-12-29T10:54:07Z ~ 11:04:57Z`）采样峰值 `working_set_bytes`；`current_bytes` 另存但不用于本表/百分比。合计为 7 容器独立峰值算术和（`sum_of_per_container_peaks_not_same_timestamp`，**非同时间戳瞬时总和**），非 `memory.current` 同时刻快照。
- 原始证据 `logs/v1_1_memory_samples.json`：`working_set_peak_total_bytes = 6,371,373,056 B` = **5.9338 GiB**（6,076.2 MiB）= 总限额 **59.34%**。

| 容器 | 限额 | working set 峰值 | 占限额 | <85% |
| --- | ---: | ---: | ---: | --- |
| `fin-pg` | 0.700 GiB (751,619,277 B) | 0.062 GiB (66,584,576 B) | 8.86% | 是 |
| `fin-mssql` | 2.000 GiB (2,147,483,648 B) | 1.459 GiB (1,566,461,952 B) | 72.94% | 是 |
| `fin-mongo` | 0.800 GiB (858,993,459 B) | 0.453 GiB (486,436,864 B) | 56.63% | 是 |
| `fin-hbase` | 1.500 GiB (1,610,612,736 B) | 1.127 GiB (1,210,634,240 B) | 75.17% | 是 |
| `fin-etl` | 3.500 GiB (3,758,096,384 B) | 2.634 GiB (2,827,706,368 B) | 75.24% | 是 |
| `fin-api` | 1.000 GiB (1,073,741,824 B) | 0.178 GiB (191,320,064 B) | 17.82% | 是 |
| `fin-web` | 0.500 GiB (536,870,912 B) | 0.021 GiB (22,228,992 B) | 4.14% | 是 |
| **合计（逐容器峰值之和）** | **10.0 GiB（10,737,418,239 B）** | **5.9338 GiB（6,076.2 MiB / 6,371,373,056 B）** | **59.34%** | **是** |

- 运行期调优：MSSQL `max server memory (MB)=768` + `DBCC DROPCLEANBUFFERS`；HBase 容器内 `HBASE_HEAPSIZE=576M` / `-Xmx576m`（不改容器限额与 `.wslconfig`）。调优前 50K 首测 `fin-mssql` 1.810 GiB/90.52%、`fin-hbase` 1.334 GiB/88.91% 超线，调优后复测全部达标。
- 采样窗口结束后重建 `fin-api`/`fin-web` 以纳入最终代码；表中两容器峰值为重建前同负载窗口值；最终 7 容器全部 running/healthy、`OOMKilled=false`、`RestartCount=0`。

### 9.6 API / 看板 / Text2SQL / E2E 与四端测试

- 8081 网关 `/api/v1/overview`、`/api/v1/segments`、`/api/v1/reconciliation`、`POST /api/v1/text2sql` 均透传 `data_origin=KAGGLE_HOME_CREDIT`、`evidence_label=实测`、`stat_date=2026-12-29`；overview `apply_cnt=50000`、`default_rate=0.08052`。
- Text2SQL 12 项正向模板 **12/12** 通过且标签全为真实源；166 条安全对抗 **0 穿透 / 0 HTTP 500 / 0 XSS 反射**（`logs/v1_1_text2sql_acceptance.json`）。
- Playwright E2E（8081，headless Chrome）`passed=true`：首屏 241.5 ms，总览 12 指标（50,000 / 8.052%），分群 17 桶 / EDUCATION 4 桶，对账 6/6 PASS，治理 24 规则且 `GOV-SEC-004=CLOSED`，HBase 真实脱敏 Key 命中 21 字段并显示实测标签，Text2SQL 正向/拦截正常，非预期 console error=0、pageerror=0、5xx=0（`logs/acceptance/v1_1_e2e.json`、`logs/acceptance/v1_1_e2e_01~06_*.png`）。
- 四端测试：宿主机 pytest **151 passed / 0 failed**（`logs/v1_1_host_pytest.out`）；`fin-api` 容器 pytest **200 passed / 0 failed**（`logs/v1_1_container_pytest.out`，2 项 HBase 测试双模式兼容并使用真实脱敏 Key）；前端 Vitest **28 passed / 0 failed**、`npm run build` rc=0（`logs/v1_1_web_vitest.out`、`logs/v1_1_web_build.out`）；Playwright E2E **passed**。
- 安全洁净扫描：`git ls-files` 零 `.env`、零密钥正则命中、零 CSV/TSV/Parquet、零 `node_modules`/`dist`/`warehouse_hdfs`；仓库历史扫描 0 违规（明细见 `logs/v1_1_real_acceptance.json` 的 `repo_security_scan` 与 `history_leak_scan`）。

### 9.7 v1.1 边界与卡点说明

- N=100,000 首轮因 3 个容器 working set 超过 85% 红线降档 N=50,000；降档后 MSSQL/HBase 仍短暂超线，经运行期内存调优后完成终版全链路复测。
- 最终切片 2,386,438 行低于 250 万名义下限约 4.5%，为真实数据自然结果，未伪造或补充数据。
- 仍为单机伪分布式形态（无 HA、无跨机容灾），`v1.0.0-mvp` 的 `from_clean_reproduction.executed=false` 历史缺口与既有 T1–T9 证据保留不动；v1.1 同样未执行破坏性清卷重建，内存调优后的终版重跑复用已有基础卷与本地真实 CSV。
- 真实源模式只在 `--core-only` 下合法；如未来切换回合成数据，须显式使用 `SYNTHETIC_*` 模式并保持 `模拟` 标签，禁止混用。

