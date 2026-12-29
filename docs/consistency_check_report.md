# 架构 / 指标 / 规则 / 案例编号交叉一致性与封版合规检查报告（T9）

- 生成时间：2026-12-29T07:06:27.655015+00:00；检查脚本：`scripts/t9_release_check.py`；机器证据：`logs/t9_acceptance.json`。
- 检查结论：**PASS**（13 项检查，失败 0 项）。验收前 HEAD：`d2c07b5a07669ad63ca8014dd9ca87fc66984911`。
- 数据标签口径：业务指标/金额/行数均为 `data_origin=SYNTHETIC_HOME_CREDIT_SEED42` / `evidence_label=模拟`；工程性能、内存、拦截率、测试数为「实测」。

## 1. 编号交叉一致性（代码 / 文档 / 测试）

- 指标编号：文档定义 **12/12**，`METRIC-001` ~ `METRIC-012`；`api-service/app/whitelist.py` 的 `METRIC_IDS` 与 12 条 `METRICS` 定义完全一致；T8 正向模板覆盖 12/12。
- 故障案例：文档定义 **6/6**，`CASE-001` ~ `CASE-006`；`CASE_IDS` 一致。
- 治理规则：文档定义 **24/24**，`governance/rules.py` 注册表 **24/24**，`api-service` 的 `GOV_RULE_IDS` 24 条一致；六维分布 `{'COMPLETENESS': 4, 'UNIQUENESS': 4, 'CONSISTENCY': 4, 'ACCURACY': 4, 'TIMELINESS': 4, 'COMPLIANCE': 4}`，严重度 `{'P0': 23, 'P1': 1}`；规则集合：`GOV-ACC-001`, `GOV-ACC-002`, `GOV-ACC-003`, `GOV-ACC-004`, `GOV-COM-001`, `GOV-COM-002`, `GOV-COM-003`, `GOV-COM-004`, `GOV-CON-001`, `GOV-CON-002`, `GOV-CON-003`, `GOV-CON-004`, `GOV-SEC-001`, `GOV-SEC-002`, `GOV-SEC-003`, `GOV-SEC-004`, `GOV-TIM-001`, `GOV-TIM-002`, `GOV-TIM-003`, `GOV-TIM-004`, `GOV-UNQ-001`, `GOV-UNQ-002`, `GOV-UNQ-003`, `GOV-UNQ-004`（含 `GOV-SEC-004`）。
- 白名单表：`risk_mart` 恰 **3 张**（`ads_portfolio_risk_d`, `dws_risk_segment_d`, `ads_recon_check_d`）；`governance/model.py`、`api-service/app/whitelist.py`、`docs/bank_risk_metrics.md` 表名与列集合一致（列数：ads_portfolio_risk_d=19, dws_risk_segment_d=20, ads_recon_check_d=13）。
- 文档↔注册表校验脚本 `scripts/verify_governance_docs.py`：`ok=True`，errors=[]。
- 负向测试夹具保留的伪编号（仅用于拦截断言）：`GOV-COM-999`, `METRIC-000`, `METRIC-013`, `METRIC-100`, `METRIC-999`；全仓未发现其他越界编号引用（unexpected={'metrics': [], 'cases': [], 'gov': []}）。

## 2. Markdown 本地相对链接检查

- 扫描 Markdown 文件 **10** 个，链接总数 8，本地相对链接 **8** 条，失效 **0** 条。
- 失效列表：[]。

## 3. README 去占位与内存口径校对

- README 占位词（待回填/占位/待补/待定/TBD/TODO/FIXME）命中：**[]**；缺失必备声明：[]；引用证据文件缺失：[]。
- 唯一内存口径：有效工作集（working set）= cgroup v2 `memory.current − inactive_file`，每容器取 645 轮采样最大值 `peak_working_set_bytes`；占限额 = `peak_working_set_bytes / mem_limit`；合计为 7 容器各自峰值的算术和（保守上界，**非同时间戳瞬时总和**）。`peak_current_bytes` 仅存于原始证据，不用于表格或百分比。

| 容器 | mem_limit (B) | working set 峰值 (B) | working set 峰值 (MiB) | 占限额 |
|---|---:|---:|---:|---:|
| fin-pg | 751,619,276 | 89,763,840 | 85.6 | 11.94% |
| fin-mssql | 2,147,483,648 | 927,662,080 | 884.7 | 43.2% |
| fin-mongo | 858,993,459 | 367,837,184 | 350.8 | 42.82% |
| fin-hbase | 1,610,612,736 | 872,017,920 | 831.6 | 54.14% |
| fin-etl | 3,758,096,384 | 249,208,832 | 237.7 | 6.63% |
| fin-api | 1,073,741,824 | 173,965,312 | 165.9 | 16.2% |
| fin-web | 536,870,912 | 24,989,696 | 23.8 | 4.65% |
| **合计（逐容器峰值之和）** | **10,737,418,239** | **2,705,444,864** | **2580.1** | **25.2%** |

- README 与 `docs/acceptance_report.md` 数值已逐项与 `logs/t8_soak.json` 原始字段核对：errors=[]。

## 4. 开源合规与声明核对

- `readme_apache_seatunnel_ack`：PASS
- `readme_modification_statement_template`：PASS
- `readme_third_party_licenses`：PASS
- `readme_home_credit_data_terms`：PASS
- `readme_synthetic_label_disclosure`：PASS
- `readme_single_machine_limitation`：PASS
- `readme_from_clean_reproduction_disclosure`：PASS
- `report_label_and_clean_rebuild_disclosure`：PASS
- `readme_memory_caliber_disclosure`：PASS

## 5. 仓库洁净、Git 历史泄漏与 .gitignore 复核

- 当前仓库扫描：tracked 206 文件；禁止目录命中 []；`.env` 入库 []；CSV/Parquet 入库 []；密钥正则命中 []；本地 `.env` 实际值泄漏 []；passed=True。
- `.gitignore` 必拦项 17 项全部命中：True（失败：[]）。
- Git 历史泄漏扫描：23 个提交、226 个历史对象路径；禁止路径 []；密钥正则命中 []；本地 `.env` 密钥值历史命中 0（检查 5 个密钥变量）。passed=True。

## 6. 数据不变性与 T1–T8 证据链

| 对象 | T8 基线 | T9 复核 | 结论 |
|---|---|---|---|
| risk_mart（1/18/6 行） | `45d894df2c2d3ba18bf4e7c386d767db0be47beddf0f6c9c51ccb607441306b7` | `45d894df2c2d3ba18bf4e7c386d767db0be47beddf0f6c9c51ccb607441306b7` | 一致 |
| risk_staging | `13dce88a0ccd8eea459005f4989f5c94fd32b9f7a198aaccb02bbd52dbea3482` | `13dce88a0ccd8eea459005f4989f5c94fd32b9f7a198aaccb02bbd52dbea3482` | 一致 |
| 主数仓 63 文件树 | `e716d435c2bb1c01cb71f8050ac20d46f2b241c658d8a5ebc1f9343a1235e050` | `e716d435c2bb1c01cb71f8050ac20d46f2b241c658d8a5ebc1f9343a1235e050` | 一致 |

| 阶段证据 | 存在 | passed | checks_total | checks_failed |
|---|---|---|---|---|
| `logs/t1_infra_acceptance.json` | True | True | None | [] |
| `logs/t2_acceptance.json` | True | True | None | [] |
| `logs/t3_acceptance.json` | True | True | None | [] |
| `logs/t4_acceptance.json` | True | True | None | [] |
| `logs/t5_acceptance.json` | True | True | None | [] |
| `logs/t6_acceptance.json` | True | True | 54 | [] |
| `logs/t7_acceptance.json` | True | True | 59 | [] |
| `logs/t8_acceptance.json` | True | True | 30 | [] |

## 7. 封版终检与交付

- 7 容器：all running/healthy/no-OOM/no-restart = True；mem_limit 合计 10,737,418,239 B = 10.0 GiB。
- 宿主机全量 pytest：151 passed / 0 failed（rc=0）。
- T8 从零复现缺口如实披露：`from_clean_reproduction.executed=False`（见 `docs/acceptance_report.md` 第 8 节与 README 局限声明）。
- 封版 Tag：`v1.0.0-mvp`（T9 封版提交创建 annotated tag 并推送 `origin`；核验记录见 `docs/handoff_2026-12-28.md` 第 17 节）。
