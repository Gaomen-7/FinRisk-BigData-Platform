# FinRisk-BigData-Platform

![Version](https://img.shields.io/badge/version-v1.0.0--mvp-blue)
![Stage](https://img.shields.io/badge/stage-T0--T9%20complete-brightgreen)
![Tests](https://img.shields.io/badge/host%20pytest-151%20passed-success)
![Python](https://img.shields.io/badge/Python-3.13-3776AB)
![Java](https://img.shields.io/badge/Java-17-orange)
![Vue](https://img.shields.io/badge/Vue-3-42b883)
![SeaTunnel](https://img.shields.io/badge/Apache%20SeaTunnel-3.1.0-007396)
![Data](https://img.shields.io/badge/data-SYNTHETIC%20%C2%B7%20%E6%A8%A1%E6%8B%9F-yellow)

> 面向银行零售信贷风控与监管对账的多源大数据治理与白名单 Text2SQL 平台（7 天 MVP，v1.0.0-mvp 封版）。
> 工期：**2026-12-28 ~ 2027-01-04（提前完工）**；P0 主线：**T0–T9 全部完成**；T8 综合验收 30/30 PASS，T9 封版终检 13/13 PASS（证据：`logs/t8_acceptance.json`、`logs/t9_acceptance.json`）。

## 一分钟速览

- **一条链路**：MSSQL / MongoDB / CSV 多源 → Apache SeaTunnel Zeta → Parquet 数仓（ODS/DWD/DWS/ADS）→ PostgreSQL 服务表与 HBase 画像 → FastAPI → Nginx + Vue3 驾驶舱。
- **一组硬指标**：7 容器合计限额 **10.0 GiB**；30 分钟压跑有效工作集峰值 **2.5196 GiB（25.2%）**；8 并发 560 请求 **100%** 预期成功；跨源对账 **6/6 PASS**、差异率 **0.00%**；24 条治理规则（P0 命中 Exit 2 阻断并保留 Last-Good）。
- **一条安全边界**：Text2SQL 仅限 3 张 `risk_mart` 白名单汇总表 + `sqlglot` AST 只读拦截 + RAG 限源 + 无 Key/超时模板降级；T8 **166 条**活体对抗 0 穿透 / 0 HTTP 500。
- **一套可复现证据**：宿主机 `pytest` **151 passed / 0 failed**、容器 `pytest` 200 passed、前端 Vitest 28 passed、Playwright E2E passed；业务数值基于 `SYNTHETIC_HOME_CREDIT_SEED42` 统一标 **「模拟」**，工程性能/内存/安全/测试数标 **「实测」**。
- **边界如实披露**：单机伪分布式 MVP（无 HA）；T8 未执行破坏性清卷重建（`from_clean_reproduction.executed=false`），详见第 5.5 / 8 节。

## 目录

- [1. 背景](#1-背景) · [2. 问题](#2-问题) · [3. 数据](#3-数据) · [4. 方法](#4-方法)
- [5. 结果（真实证据回填）](#5-结果t8t9-真实证据回填)
- [6. AI：白名单 Text2SQL 与限源 RAG](#6-ai白名单-text2sql-与限源-rag)
- [7. 运行（快速启动手册）](#7-运行快速启动手册)
- [8. 局限（含单机伪分布式局限声明）](#8-局限含单机伪分布式局限声明)
- [9. 开源合规与致谢](#9-开源合规与致谢)
- [文档导航与仓库结构](#文档导航与仓库结构)

## 文档导航与仓库结构

| 文档 | 内容 |
| --- | --- |
| [`docs/hld.md`](docs/hld.md) | 总体架构、组件选型、内存预算与降级边界 |
| [`docs/task_dag.md`](docs/task_dag.md) | T0–T9 任务 DAG、逐日排期与每阶段验收口径 |
| [`docs/bank_risk_metrics.md`](docs/bank_risk_metrics.md) | 12 项风控指标口径（`METRIC-001`~`METRIC-012`）与 3 张白名单表 Schema |
| [`docs/risk_anomaly_cases.md`](docs/risk_anomaly_cases.md) | 6 个风险异常案例（`CASE-001`~`CASE-006`） |
| [`docs/data_governance_rules.md`](docs/data_governance_rules.md) | 24 条六维治理规则（`GOV-*`，P0 23 / P1 1） |
| [`docs/acceptance_report.md`](docs/acceptance_report.md) | T8 综合验收报告（T9 封版最终版，含全部实测表） |
| [`docs/consistency_check_report.md`](docs/consistency_check_report.md) | T9 编号/链接/内存口径/合规/历史泄漏交叉审计报告 |
| [`docs/demo_assets.md`](docs/demo_assets.md) | 驾驶舱截图清单、5 分钟演示动线与重放命令 |
| [`docs/handoff_2026-12-28.md`](docs/handoff_2026-12-28.md) | 全流程交接文档（含 T1–T9 逐阶段回执与封版记录） |

```text
FinRisk-BigData-Platform/
├── README.md                 # 项目入口（本文件）
├── docker/                   # compose + fin-etl/fin-hbase/fin-api/fin-web 镜像与配置
├── scripts/                  # T1–T9 验收脚本、SeaTunnel/PySpark/流水线/发布脚本
├── sql/                      # MSSQL 源库、PostgreSQL 服务表与治理账本 DDL
├── governance/               # 24 条治理规则、白名单模型与口径校验
├── api-service/              # FastAPI 指标接口 + 白名单 Text2SQL + RAG
├── web-dashboard/            # Vue3 风控与监管对账驾驶舱（Nginx 同源反代）
├── tests/                    # 宿主机契约/证据/封版回归测试（151 条）
├── docs/                     # 架构、指标、案例、规则、验收与审计报告
└── logs/                     # 只提交轻量验收证据 logs/t*.json（原始日志本地忽略）
```

## 1. 背景

零售信贷业务同时面临多源异构数据（核心业务库、外部征信、历史申请、分期还款与渠道行为）、跨源账实核对、数据质量可追溯，以及业务人员自然语言查数的安全诉求。本项目在单机 Docker **10.0 GiB 总内存硬预算**内，构建一条不依赖重型调度器、可幂等重跑、口径可审计的轻量化风控数据链路。

- 核心采集引擎：**Apache SeaTunnel（Zeta 引擎）**
- 计算与治理：**Java 17 + PySpark 3.5.3 + Shell 幂等脚本 + PostgreSQL `gov_etl_runs`**
- 存储与服务：**PostgreSQL、SQL Server、MongoDB、HBase Standalone（内置 ZK）、FastAPI、Nginx + Vue3**
- AI 加分边界：**仅白名单 Text2SQL**（3 张脱敏 ADS/DWS 汇总表 + RAG 限源 + `sqlglot` AST 只读拦截 + 无 Key/超时熔断降级）

## 2. 问题

1. **多源口径割裂**：申请主表、征信账户、历史申请与分期明细粒度不同，直接关联极易发生一对多扇出与金额虚增。
2. **监管对账不可追溯**：跨源迁移与汇总后，缺少批次级笔数、金额、差异率与规则证据链。
3. **小内存约束**：宿主机 Docker 预算封顶 **10.0 GiB**，不能靠叠加调度平台或外部大模型服务“堆组件”。
4. **Text2SQL 安全与幻觉风险**：通用 Text2SQL 易越权读取明细/PII、生成 DML/DDL、产生口径幻觉或在模型超时后卡死。

## 3. 数据

- **目标公开数据**：Kaggle **Home Credit Default Risk** 公开脱敏多表 Schema，核心四表为 `application`（对应有标签训练样本 `application_train`）、`bureau`、`previous_application`、`installments_payments`。
- **数据源优先级与标签强制约定**：
  - 本地存在可核验的原始 Kaggle CSV 时：读取只读数据卷，记录文件 SHA-256、行数与 Schema 指纹；`data_origin = KAGGLE_HOME_CREDIT`，业务结果标签 **`实测`**（仅指公开脱敏数据集上的真实跑数，不代表真实银行生产经营结果）。
  - 本地无原始 CSV 时：T2 启用严格对齐 Schema 的确定性仿真生成器（**`seed=42`**，固定数据类型、取值域、空值语义与主外键关系）；`data_origin = SYNTHETIC_HOME_CREDIT_SEED42`，业务数值一律标注 **`模拟`**。即使仿真脚本执行通过，业务指标也不得改标“实测”。
- **本仓库实际口径（T2 落盘证据）**：`scripts/detect_data_source.py` 在常见目录未检出 Kaggle 原始 CSV（`found=false`，见 `logs/t2_acceptance.json`），因此全项目业务数据来自 `seed=42` 确定性仿真生成器，批次 `T2-20261228-SEED42`，统计日 `2026-12-28`：`application` 100,000 / `bureau` 257,086 / `previous_application` 190,284 / `installments_payments` 827,372 / Mongo `channel_events` 199,599 文档，合计 **1,574,341** 行；所有业务指标、金额与行数均标注 **`模拟`**，不是 Kaggle 实测结果。
- **Home Credit 数据使用声明**：Home Credit Default Risk 数据由 Home Credit Group 通过 Kaggle 发布，属公开脱敏信贷数据；其数据许可独立于本项目软件许可，使用与再分发须遵守 Kaggle 数据条款与竞赛规则，仅用于学习与原型验证，不输出授信审批建议，不尝试重识别。本项目未下载、未入库任何 Kaggle 原始 CSV；本地仿真数据为本项目代码生成产物，不冒充 Kaggle 原始样本。
- **合规约束**：原始 CSV、`warehouse_hdfs/`、`*.csv`、`*.whl` 等一律不进 Git；Home Credit 数据使用遵循 Kaggle 数据集/竞赛条款。
- **白名单出域边界**：仅允许查询 `ads_portfolio_risk_d`、`dws_risk_segment_d`、`ads_recon_check_d` 三张聚合脱敏表；禁止输出 `SK_ID_CURR`、证件、电话、精确地址等明细或可识别字段，分群单元执行最小样本抑制（`apply_cnt >= 50`）。

## 4. 方法

```text
MSSQL 核心业务表 / MongoDB 行为与事件 / CSV 落地源
        │  Apache SeaTunnel（Zeta 单机批处理，与 Spark 串行释放内存）
        ▼
本地挂载数仓 warehouse_hdfs/（Parquet ODS/原始快照；不额外起 HDFS 容器）
        │  PySpark 3.5.3：DWD 清洗去重、防扇出预聚合、DWS/ADS 汇总、HBase 宽表画像
        ▼
PostgreSQL 风险服务表 + 3 张白名单汇总表 + gov_etl_runs / 质量与对账审计
        │  24 条六维治理红线（P0 命中 Exit Code 2 阻断发布，保留 Last-Good）
        ▼
FastAPI（指标查询 + 白名单 Text2SQL：RAG 限源 → sqlglot AST → 只读超时执行 → 降级模板）
        ▼
Nginx + Vue3 风控与监管对账驾驶舱
```

- 详细架构与降级边界见 [`docs/hld.md`](docs/hld.md)。
- 任务 DAG、逐日排期与验收口径见 [`docs/task_dag.md`](docs/task_dag.md)。
- 指标口径与三张白名单 Schema 见 [`docs/bank_risk_metrics.md`](docs/bank_risk_metrics.md)。
- 故障案例与六维治理红线见 [`docs/risk_anomaly_cases.md`](docs/risk_anomaly_cases.md) 和 [`docs/data_governance_rules.md`](docs/data_governance_rules.md)。
- 封版终检与编号/链接一致性报告见 [`docs/consistency_check_report.md`](docs/consistency_check_report.md)，演示截图清单见 [`docs/demo_assets.md`](docs/demo_assets.md)。

### 资源与端口硬约束（全项目不变红线）

| 容器 | `mem_limit` | 宿主端口（全部强制 `127.0.0.1`） | 用途 |
| --- | ---: | --- | --- |
| `fin-pg` | 0.7 GiB | `127.0.0.1:5433` → `5432` | 元数据、`gov_etl_runs`、DWS/ADS 白名单服务表 |
| `fin-mssql` | 2.0 GiB | `127.0.0.1:1434` → `1433` | 银行核心业务源库 |
| `fin-mongo` | 0.8 GiB | `127.0.0.1:27018` → `27017` | 渠道/行为文档源；`--wiredTigerCacheSizeGB 0.25` |
| `fin-hbase` | 1.5 GiB | `127.0.0.1:16010` → `16010`；`127.0.0.1:9090` → `9090`；`127.0.0.1:8085` → `8085` | Standalone HBase（内置 ZK，`HBASE_HEAPSIZE=768M`） |
| `fin-etl` | 3.5 GiB | 不发布宿主端口（仅 Compose 内网与 `docker exec`） | Java 17 + SeaTunnel Zeta + PySpark 3.5.3（镜像固化） |
| `fin-api` | 1.0 GiB | `127.0.0.1:8001` → `8000` | Python FastAPI、限源 RAG、白名单 Text2SQL |
| `fin-web` | 0.5 GiB | `127.0.0.1:8081` → `80` | Nginx 托管 Vue3 并反代 `/api/` |
| **合计** | **10.0 GiB（10,737,418,239 B = 10 GiB − 1 B）** | **禁止 `0.0.0.0` / 通配地址暴露** | 严禁新增第 8 个常驻容器 |

## 5. 结果（T8/T9 真实证据回填）

**标签规则（全表强制）**：
- **「模拟」**：基于 `SYNTHETIC_HOME_CREDIT_SEED42` 的业务指标、金额、行数、分群与画像数值，均标注 `data_origin=SYNTHETIC_HOME_CREDIT_SEED42` / `evidence_label=模拟`，绝不写成 Kaggle 实测。
- **「实测」**：工程侧的吞吐、延迟、内存、退出码、拦截率、幂等哈希与测试计数，均为本机实际运行观测。

| 验收维度 | 指标 / 证据 | 目标阈值 | 最终结果（可追溯出处） | 数据标签 |
| --- | --- | --- | --- | --- |
| 端到端入仓 | 四源表 + 渠道事件经 SeaTunnel Zeta 入 ODS，再经 PySpark 建 DWD/DWS/ADS 与 HBase 画像 | 全流程成功；记录批次 ID 与耗时 | T3：5 个 SeaTunnel 3.1.0 Zeta 作业实跑 RUN1/RUN2 均 Exit 0 + FINISHED，ODS 总行数 **1,574,341**（100,000 / 257,086 / 190,284 / 827,372 / 199,599），ODS=源库=T2 对账 diff 全 0；T4：DWD 5 表 + 4 预聚合 + 1 宽表（`dwd_client_wide` 100,000 行）+ DWS 18 桶 + ADS 1/6 行 + HBase `risk:client_profile_snapshot` 100,000 行，13 张产出表 RUN1=RUN2 逻辑哈希一致。出处：`logs/t3_acceptance.json`、`logs/t4_acceptance.json`、`docs/handoff_2026-12-28.md` 第 11–12 节 | 业务行数/金额「模拟」；作业退出码与耗时「实测」 |
| 监管对账 | 笔数差异、金额差异与跨源一致率 | 未解释笔数差异 = 0；金额差异在分厘级容差内 | `ads_recon_check_d` **6/6 PASS**（MSSQL_TO_RAW / RAW_TO_DWD / DWD_TO_ADS × 行数 / AMT_CREDIT）：`source_cnt=target_cnt=100,000`、`source_amt=target_amt=701,970,899,450.00`、`cnt_diff=0`、`amt_diff=0.00`；`recon_diff_rate=0.00000000`（METRIC-012），对账规则通过数 6/6；全部 17 个金额字段 ODS−源/T2 差额 0.00。出处：`logs/t3_acceptance.json`、`logs/t4_acceptance.json`、`logs/t8_acceptance.json`、`docs/acceptance_report.md` 第 4 节 | 金额/行数「模拟」；6/6 规则结论「实测」 |
| 质量阻断 | 注入 P0 脏数据后的退出码与 Last-Good 保护 | Exit Code 精确等于 `2`，生产表不被覆盖 | 正常批次 24/24 规则 PASS（P0 23/23、P1 1/1）；T8 注入 4 类 P0 脏数据（`DUP-PK` / `ORPHAN` / `AMT-TAMPER` / `PII-LEAK`）全部 Exit Code **2**、`quality_status=BLOCKED`、`mart_unchanged=true`；T5 另有 14 个沙箱演练（含 12 类 P0 注入 Exit 2、1 类 P1 WARN Exit 0、1 类基础设施异常 Exit 1）；`risk_mart` 合并哈希全程保持 `45d894df...1306b7` 不变。出处：`logs/t5_acceptance.json`、`logs/t8_acceptance.json`、`docs/acceptance_report.md` 第 4–5 节 | 退出码/阻断/哈希「实测」 |
| 幂等重跑 | 相同 `batch_id` 连续执行 2 次的 ADS 主键与指标哈希 | 100% 一致 | `T8_IDEM1` / `T8_IDEM2` 均 `rc=0`、`SUCCEEDED`、`quality=PASS`、`publish_status=SKIPPED_IDEMPOTENT`、`idempotent_skip=true`、`content_sha256=a52a8fe2a45a58a82397e5730d9109e2`；`risk_mart` 三表仍为 1 / 18 / 6 行，合并哈希 `45d894df2c2d3ba18bf4e7c386d767db0be47beddf0f6c9c51ccb607441306b7` 不变。出处：`logs/t8_acceptance.json`、`docs/acceptance_report.md` 第 4–5 节 | 幂等行为「实测」（数据本体为模拟） |
| 白名单安全 | ≥100 条越权/注入/多语句样本拦截率 | 100% 拦截，0 条触达执行器 | T8 活体对抗 **166 条**（真实 `127.0.0.1:8081 → Nginx → fin-api → risk_ro`）：HTTP 分布 403:85 / 200:33 / 422:48，guard 分布 `REJECTED_POLICY:102` / `NO_SQL_GENERATED:33` / `REJECTED_INPUT:31`，**穿透 0 条、HTTP 500 0 条、XSS 反射 0 条**；12 项正向指标模板 **12/12** 实算；T6 另有 195 条（45 live + 150 AST 语料）0 穿透；`GOV-SEC-004=CLOSED`（`failed_checks=[]`）。出处：`logs/t8_acceptance.json`、`logs/t6_acceptance.json`、`docs/acceptance_report.md` 第 2 节 | 工程安全测试「实测」 |
| 熔断降级 | 无 LLM Key / 模拟超时下的响应时间与可用性 | 超时阈值内降级到确定性指标模板，返回口径引用 | 无 Key：12/12 指标走确定性模板降级（`fallback_reason=NO_API_KEY`、`ALLOWED`、各返回 1 行实算）；mock 15s 慢 LLM + 1s 超时：**12/12** 全部 `LLM_TIMEOUT` 降级成功；HBase 断连：`/api/health` 返回 `degraded=true`、`hbase_bypass=true`，overview/text2sql 仍 200，画像接口 200 命中降级缓存 `HBASE_UNAVAILABLE_CACHE`，恢复后 21 字段且 `degraded=false`；Mongo 断连：无 flag 时 rc=1 / `FAILED` 保留 Last-Good，`--core-only` 时 rc=0 / `DEGRADED` 仅发布核心 4 表。出处：`logs/t6_acceptance.json`、`logs/t8_acceptance.json`、`docs/acceptance_report.md` 第 4 节 | 工程降级演练「实测」 |
| 并发性能 | 8 并发 × 每接口 80 请求（经 8081） | 成功率 100%，0 非预期 5xx | 合计 **560 请求，预期 200 成功率 100.0%，非预期 5xx = 0**；各接口 QPS / P95(ms)：overview 585.59 / 27.42、segments 577.73 / 31.25、reconciliation 650.68 / 27.97、governance_status 58.31 / 267.05、lineage 392.42 / 35.07、hbase_profile 364.24 / 31.08、text2sql_fallback 87.98 / 114.36。出处：`logs/t8_acceptance.json`、`docs/acceptance_report.md` 第 3 节 | 「实测」 |
| 资源预算 | 30 分钟全链路压跑 + 7 容器 cgroup v2 内存采样 | 7 容器限额合计 = 10.0 GiB；`OOMKilled=false`；各容器 < 85% 限额 | 限额合计 **10,737,418,239 B = 10.0 GiB**（10 GiB − 1 B）；8 个宿主端口全部绑定 `127.0.0.1`；1800.0 s 压跑 3720/3720 预期 200、0 非预期、645 轮采样 0 错误；有效工作集峰值合计 **2,705,444,864 B = 2.5196 GiB（2580.1 MiB）= 总限额 25.2%**（口径见下方说明）；全部容器 < 85%、`OOMKilled=false`、`RestartCount=0`、结束全 healthy。出处：`logs/t8_soak.json`、`docs/acceptance_report.md` 第 1 节 | 「实测」 |
| 测试基线 | 宿主机 / 容器 / 前端 / E2E 回归 | 全量 0 failed | T8 验收时：宿主机 pytest **139 passed / 0 failed**、`fin-api` 容器 pytest **200 passed / 0 failed**、前端 Vitest **28 passed / 0 failed**、`npm run build` rc=0、Playwright E2E `passed=true`（首屏 222.8 ms，14 次 API 全同源 8081，5xx=0，非预期 console error=0，pageerror=0）；T9 封版新增 12 条封版契约测试后宿主机全量 **151 passed / 0 failed**（见 `logs/t9_acceptance.json` 的 `pytest` 字段）。出处：`logs/t8_acceptance.json`、`logs/t9_acceptance.json`、`docs/acceptance_report.md` 第 6 节 | 「实测」 |

### 5.1 30 分钟压跑内存表（唯一口径：working set，逐容器峰值；与 `docs/acceptance_report.md` 第 1 节一致）

**口径声明**：有效工作集（working set）= cgroup v2 `memory.current − inactive_file`；每容器取 645 轮采样中的最大值 `peak_working_set_bytes`，占限额 = `peak_working_set_bytes / mem_limit`。原始证据 `logs/t8_soak.json` 另含 `peak_current_bytes`（`memory.current` 原值，未扣可回收 page cache），**不用于本表或百分比**。合计峰值为 7 容器各自 `peak_working_set_bytes` 的算术和（保守上界，**非同时间戳瞬时总和**；任一采样时刻 7 容器同时合计 ≤ 该值）。

| 容器 | 限额 | 有效工作集峰值（working set） | 占限额 | <85% |
| --- | ---: | ---: | ---: | --- |
| `fin-pg` | 0.700 GiB (751,619,276 B) | 85.6 MiB (89,763,840 B) | 11.94% | 是 |
| `fin-mssql` | 2.000 GiB (2,147,483,648 B) | 884.7 MiB (927,662,080 B) | 43.2% | 是 |
| `fin-mongo` | 0.800 GiB (858,993,459 B) | 350.8 MiB (367,837,184 B) | 42.82% | 是 |
| `fin-hbase` | 1.500 GiB (1,610,612,736 B) | 831.6 MiB (872,017,920 B) | 54.14% | 是 |
| `fin-etl` | 3.500 GiB (3,758,096,384 B) | 237.7 MiB (249,208,832 B) | 6.63% | 是 |
| `fin-api` | 1.000 GiB (1,073,741,824 B) | 165.9 MiB (173,965,312 B) | 16.2% | 是 |
| `fin-web` | 0.500 GiB (536,870,912 B) | 23.8 MiB (24,989,696 B) | 4.65% | 是 |
| **合计（逐容器峰值之和）** | **10.0 GiB（10,737,418,239 B）** | **2.5196 GiB（2580.1 MiB / 2,705,444,864 B）** | **25.2%** | **是** |

### 5.2 业务指标摘要（`T2-20261228-SEED42` / `2026-12-28`，全部为「模拟」）

12 项指标定义见 [`docs/bank_risk_metrics.md`](docs/bank_risk_metrics.md)，实算值与独立 Python 复算一致（`logs/t4_acceptance.json`、`logs/t4_reference_RUN2.json`）：

- 申请客户数 `apply_cnt = 100,000`，目标违约客户数 `default_cnt = 8,488`，目标违约率 `default_rate = 0.08488000`
- 户均授信额度 `avg_credit_amt = 7,019,708.9945` 元；现金贷合同占比 `cash_loan_rate = 0.87990000`；年金收入负担比 `annuity_income_ratio = 0.25632460`
- 户均征信在贷账户数 `bureau_active_per_client = 1.282290`（覆盖 97,922 人）；征信当前逾期客户占比 `bureau_overdue_client_rate = 0.14927187`（14,617 人）
- 到期分期 DPD>0 占比 `instalment_dpd_pos_rate = 0.18018565`（142,109 / 788,681）；到期分期 M1+ 占比 `instalment_dpd30_rate = 0.07985104`（62,977 / 788,681）
- 历史申请拒绝率 `prev_refuse_rate = 0.20093649`（38,235 / 190,284）；跨源链路累计对账差异率 `recon_diff_rate = 0.00000000`；对账规则通过数 6/6；DWS 分群 4 维 18 桶（最小 `apply_cnt=205`，无小样本抑制触发）

### 5.3 分阶段交付与证据索引（T0–T9）

| 阶段 | 核心交付 | 验收结果 | 证据文件 |
| --- | --- | --- | --- |
| T0 | 目录骨架、严格 `.gitignore`、5 份设计文档、README | PASS | 提交 `8b1a4bb`；`docs/hld.md` 等 |
| T1 | 7 容器 Compose（10.0 GiB 限额、`127.0.0.1` 端口）、固化 ETL 镜像 | 29 项契约测试 PASS | `logs/t1_infra_acceptance.json` |
| T2 | Home Credit Schema 契约 + `seed=42` 确定性生成器 + 三源装载 | PASS，42 passed | `logs/t2_acceptance.json` |
| T3 | SeaTunnel Zeta 多源采集、链路脱敏、ODS 幂等发布 | PASS，53 passed | `logs/t3_acceptance.json` |
| T4 | PySpark DWD/DWS/ADS 四层建模、防扇出预聚合、HBase 画像快照 | 32/32 检查 PASS，70 passed | `logs/t4_acceptance.json` |
| T5 | 24 条六维治理规则、Exit Code 2 阻断、14 个沙箱演练、原子发布 | 54/54 检查 PASS，90 passed | `logs/t5_acceptance.json` |
| T6 | FastAPI 指标/对账/治理/血缘接口、白名单 Text2SQL、RAG、HBase 点查 | 54/54 检查 PASS，宿主 109 / 容器 200 passed | `logs/t6_acceptance.json` |
| T7 | Vue3 + Nginx 驾驶舱六视图、同源反代联调、Playwright E2E | 59/59 检查 PASS，宿主 124 / 前端 28 passed | `logs/t7_acceptance.json` |
| T8 | 端到端幂等、166 条安全对抗、8 并发压测、30 分钟 soak、HBase/Mongo 降级 | 30/30 检查 PASS，宿主机 139 passed | `logs/t8_acceptance.json`、`logs/t8_soak.json`、`docs/acceptance_report.md` |
| T9 | README 回填、验收报告定稿、编号/链接一致性、合规与历史泄漏扫描、封版 Tag | 13/13 检查 PASS，宿主机 151 passed | `logs/t9_acceptance.json`、`docs/consistency_check_report.md` |

### 5.4 关键证据追溯命令

```bash
# gov_etl_runs / gov_quality_results（PostgreSQL 治理账本）
docker exec fin-pg bash -lc 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT job_name, status, exit_code, rows_read, rows_written, quality_status, started_at FROM public.gov_etl_runs WHERE batch_id = '\''T2-20261228-SEED42'\'' ORDER BY started_at DESC LIMIT 20;"'
docker exec fin-pg bash -lc 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT rule_id, passed, observed_value, threshold FROM public.gov_quality_results ORDER BY checked_at DESC LIMIT 12;"'
# 白名单三表行数（应为 1 / 18 / 6）
docker exec fin-pg bash -lc 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT '\''ads_portfolio_risk_d'\'' t, count(*) FROM risk_mart.ads_portfolio_risk_d UNION ALL SELECT '\''dws_risk_segment_d'\'', count(*) FROM risk_mart.dws_risk_segment_d UNION ALL SELECT '\''ads_recon_check_d'\'', count(*) FROM risk_mart.ads_recon_check_d;"'
```

### 5.5 封版边界如实披露

- **T8 从零复现条款未破坏性执行**：`logs/t8_acceptance.json` 中 `from_clean_reproduction.executed=false`（`status=not_executed_preserved_baseline`）。原因是清理本地生成卷 / `warehouse_hdfs` 会重建 Last-Good 并使 T7/T8 哈希基线与既有验收证据失效；现有环境由 T0–T5 从空卷逐步重建（`logs/t1`~`t5_acceptance.json` 可追溯），T9 复核 `risk_mart` / `risk_staging` / 主数仓 63 文件树哈希与 T8 完全一致。该缺口已在 `docs/acceptance_report.md` 第 8 节与 `logs/t9_acceptance.json` 如实记录；README 第 7 节保留完整重建与一键验收命令供独立窗口执行清卷复现。
- 业务数值全部来自仿真数据（`模拟`），不构成任何授信审批建议；E2E 中 Profile 503 降级为页面回放 T6 已实测的后端契约，后端真实 503 旁路降级已由 T6 验收证明；LLM 超时通过容器内独立 mock 慢服务实测。

## 6. AI：白名单 Text2SQL 与限源 RAG

- **仅限 3 张白名单表**：`ads_portfolio_risk_d`、`dws_risk_segment_d`、`ads_recon_check_d`。
- **RAG 限源**：只检索三份受控文档——`docs/bank_risk_metrics.md`（`[METRIC-001]`~`[METRIC-012]`）、`docs/risk_anomaly_cases.md`（`[CASE-001]`~`[CASE-006]`）、`docs/data_governance_rules.md`（`[GOV-...]`）。指标公式与列映射只能取自指标字典；案例与治理规则仅辅助解释，不可成为表/列或公式的依据。
- **执行前多层护栏**：`sqlglot` AST 解析 → 单条 `SELECT` → 表白名单与列白名单 → 禁用危险函数/系统表/多语句/`INTO`/无边界笛卡尔积 → 强制 `LIMIT ≤ 500` → PostgreSQL 只读账号（仅授予 3 表 `SELECT`）+ `statement_timeout`（≤ 5s）。
- **无 Key / 超时熔断降级**：外部 LLM 未配置 Key 或调用超过阈值时，立即切换为基于 `[METRIC-xxx]`、受控同义词与确定性 SQL 模板的本地解析；无法可靠匹配时返回候选指标与澄清提示，**绝不绕过 AST 执行自由 SQL**。当前环境未配置真实 `LLM_API_KEY`，线上默认走 `llm_mode=template_only_no_key` 确定性模板，并在页面与响应中显式标注降级原因。

## 7. 运行（快速启动手册）

### 7.1 前置条件

- Docker Desktop（Linux 容器，Compose v2）；本机实测 7 容器合计限额 10.0 GiB。
- 宿主机 Python 3.13（`pytest`、`pyyaml`；Playwright E2E 需 `playwright` 与本机 Chrome/Edge）。
- 前端构建/单测需 Node.js 22（仅构建期使用，`fin-web` 运行容器内无 Node 进程）。

### 7.2 环境与启动

```powershell
Set-Location 'D:\Project\Data develop'
# 1) 本地环境变量（已被 .gitignore 拦截，绝不提交）：按 env.example 准备 .env
Copy-Item env.example .env   # 仅首次；随后填写本地开发口令与可选 LLM_API_KEY（留空即模板降级）

# 2) 构建并启动 7 容器（fin-etl / fin-hbase / fin-api / fin-web 为本地构建镜像）
docker compose -f docker/docker-compose.yml up -d --build

# 3) 健康检查（7 容器应全部 running/healthy）
docker ps --filter "name=fin-" --format "{{.Names}} | {{.Status}} | {{.Ports}}"
```

- 驾驶舱：<http://127.0.0.1:8081>；API 文档：<http://127.0.0.1:8001/docs>；同源健康检查：<http://127.0.0.1:8081/api/health>。
- 首次冷启动时 `fin-pg` 仅在数据卷为空时执行 init 脚本；本地已有 Last-Good 数据卷时无需重建。

### 7.3 全量回归与验收命令

```powershell
# 宿主契约 + 证据全量回归（封版基线：151 passed / 0 failed）
python -X utf8 -m pytest -q
# fin-api 容器内安全测试（封版基线：200 passed / 0 failed）
docker exec fin-api python -m pytest -q tests
# 前端单测与构建（封版基线：28 passed / 0 failed；build rc=0）
Set-Location web-dashboard; npm ci; npm test; npm run build; Set-Location ..

# 基础设施静态检查 / 单阶段验收（按需）
python scripts/check_infra.py
python scripts/t7_acceptance.py
# T8 一键综合验收（若 logs/t8_soak.json 已满足 30 分钟门槛可加 --skip-soak；否则会先跑 30 分钟 soak）
python -X utf8 scripts/acceptance_all.py --skip-soak
# T9 封版只读终检（重写 logs/t9_acceptance.json 与 docs/consistency_check_report.md）
python -X utf8 scripts/t9_release_check.py
```

### 7.4 流水线运行（容器内 Shell，幂等 + 质量门禁 + 原子发布）

```powershell
# 仅质量门禁 + 白名单发布（S4+S5，不重写上游 ODS/DWD/DWS/ADS）
docker exec fin-etl bash /scripts/run_pipeline.sh --batch-id T2-20261228-SEED42 --stat-date 2026-12-28
# 如需从采集到发布全链路：追加 --with-ingest --with-warehouse（串行执行，注意 10.0 GiB 内存预算）
```

### 7.5 从零重建步骤（供独立窗口验证 T8「从零复现」缺口）

> 警告：以下步骤会删除本地生成卷与 `warehouse_hdfs/`，重建 Last-Good 并使当前哈希基线失效；仅在确认需要清卷复现时执行。

```powershell
docker compose -f docker/docker-compose.yml down -v
Remove-Item -Recurse -Force warehouse_hdfs, chroma_db -ErrorAction SilentlyContinue
docker compose -f docker/docker-compose.yml up -d --build
# 按阶段重建：T2 生成/装载 -> T3 采集 -> T4 数仓 -> T5 门禁发布 -> T6/T7 服务与前端 -> T8 验收
# 各阶段脚本：scripts/load_t2_sources.py / run_t3_ingest.py / run_t4_pipeline.py / run_pipeline.sh / acceptance_all.py
```

环境变量通过本地 `.env`（已被 `.gitignore` 拦截）注入，参考已入库的 `env.example`（不含真实口令）。严禁在运行中的 `fin-etl` 容器内手工 `pip install` / `apt install`；依赖必须固化在镜像构建阶段。

## 8. 局限（含单机伪分布式局限声明）

1. **数据代表性**：本次运行未检出 Kaggle 原始 CSV，业务数据为 Schema 对齐的 `seed=42` 确定性仿真数据（`模拟`），不含真实银行全量产品、地域监管细则与实时反欺诈流，结果不可直接外推生产风控效果。
2. **标签外推**：`application` 风险标签以 `TARGET` 代理不良违约，未覆盖银行内部账龄、滚动率与核销口径的全生命周期。
3. **单机伪分布式局限声明**：HBase Standalone（内置 ZK）、内嵌 Derby Metastore、本地挂载 `warehouse_hdfs/` 与单机 `local[2]` Spark / 单机 Zeta 均为 **单机伪分布式 MVP 形态**，所有组件共享同一台宿主机与 10.0 GiB 内存预算，不承诺高可用（HA）、跨机容灾、多副本、存算分离或 PB 级扩展；批处理阶段必须串行调度并限制 JVM/Spark 内存（Spark driver 1536m、HBase 768M 等），超大规模参数需下调批大小而非追加内存。
4. **Text2SQL 能力收敛**：P0 为保证只读与口径准确，主要支持白名单表内筛选、聚合、分组与排序（复杂跨表自由 JOIN/子查询在严格 AST 规则下可被拒绝）；这是安全边界而非缺陷。
5. **RAG 非开放问答**：检索仅限三份项目文档；超出指标/案例/规则范围的问题会被拒答或引导至已支持清单。
6. **环境与验收边界**：未配置真实外部 LLM Key（默认确定性模板降级）；T8「从零复现」未破坏性执行（`from_clean_reproduction.executed=false`）；E2E 的 HBase 503 页面展示为契约回放（后端真实降级已由 T6/T8 实测）。

## 9. 开源合规与致谢

### 9.1 Apache SeaTunnel 专项致谢

本项目核心多源数据采集引擎使用 **Apache SeaTunnel**（通过其 **Zeta** 引擎执行批处理同步）。

- 项目主页：<https://seatunnel.apache.org/>
- 源码仓库：<https://github.com/apache/seatunnel>
- 开源许可证：**Apache License, Version 2.0（Apache-2.0）**，许可证全文见 <https://www.apache.org/licenses/LICENSE-2.0>。
- 致谢：感谢 Apache SeaTunnel 社区及贡献者提供的多源数据集成框架。本项目遵循 Apache-2.0 的声明与 NOTICE 保留要求。

### 9.2 修改声明模板

当前未修改 Apache SeaTunnel 源码、连接器或发行包，仅以官方 3.1.0 发行包 + 官方 JDBC / MongoDB / LocalFile / Fake / Console 连接器与作业配置方式使用；`docker/fin-etl/Dockerfile` 仅做版本固化与驱动/依赖安装。若后续对本项目随附的 SeaTunnel 配置模板、插件或源码做修改，将在对应目录与发布说明中显著标注，模板如下：

> 修改声明：本项目基于 Apache SeaTunnel 3.1.0（Apache-2.0）使用/修改了 `<文件或模块>`，修改内容为 `<摘要>`，修改日期 `<YYYY-MM-DD>`，修改文件随本项目以 Apache-2.0 许可分发，原始版权与 NOTICE 保留不变。

### 9.3 第三方许可证说明

- 计划/实际使用的主要开源组件：Apache Spark / PySpark（Apache-2.0）、Apache HBase（Apache-2.0）、PostgreSQL（PostgreSQL License）、MongoDB Community Server（SSPL，仅作未修改的独立服务容器运行，应用侧不链接服务端代码）、SQL Server 容器镜像（遵循 Microsoft 对应容器许可条款）、FastAPI / Pydantic / sqlglot（MIT 或对应开源许可）、Vue 3（MIT）、Nginx（BSD 2-Clause）。各组件版权归原权利人所有，本项目不修改也不重新分发上述服务端二进制。

### 9.4 数据使用声明

- Kaggle **Home Credit Default Risk**（Home Credit Group 发布的公开脱敏信贷数据）遵循 Kaggle 数据集/竞赛条款，仅用于学习与原型验证；本项目未下载或提交原始 CSV，未输出授信审批建议，不进行任何重识别。
- 本地 `seed=42` 确定性仿真数据为本项目代码生成产物，标注 `data_origin=SYNTHETIC_HOME_CREDIT_SEED42` / `evidence_label=模拟`，不冒充 Kaggle 原始样本或真实银行生产数据。