# FinRisk-BigData-Platform

> 面向银行零售信贷风控与监管对账的多源大数据治理与白名单 Text2SQL 平台（7 天 MVP）。
> 工期：**2026-12-28 ~ 2027-01-04**；P0 主线：**T0–T9**；当前阶段：**T0（骨架、协议与设计基线）**。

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
- **合规约束**：原始 CSV、`warehouse_hdfs/`、`*.csv`、`*.whl` 等一律不进 Git；Home Credit 数据使用遵循 Kaggle 数据集/竞赛条款，仅用于学习与原型验证，不输出授信审批建议。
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
| **合计** | **10.0 GiB** | **禁止 `0.0.0.0` / 通配地址暴露** | 严禁新增第 8 个常驻容器 |

## 5. 结果（占位，T8/T9 回填）

> **T0 阶段仅交付目录、协议与设计文档，尚未产生任何金融业务跑数结果。** 下表所有数值均为待回填占位，严禁在验收前填写推测值。

| 验收维度 | 指标/证据 | 目标阈值 | 当前结果 | 数据标签 |
| --- | --- | --- | --- | --- |
| 端到端入仓 | 四源表 ODS→DWD 成功率与耗时 | 全流程成功；记录批次 ID 与耗时 | 待 T8 回填 | 待按数据源标注 `实测` 或 `模拟` |
| 监管对账 | 笔数差异、金额差异与跨源一致率 | 未解释笔数差异 = 0；金额差异在分厘级容差内 | 待 T8 回填 | 同上 |
| 质量阻断 | 注入 P0 脏数据后的退出码与 Last-Good 保护 | Exit Code 精确等于 `2`，生产表不被覆盖 | 待 T8 回填 | 同上 |
| 幂等重跑 | 相同 `batch_id` 连续执行 2 次的 ADS 主键与指标哈希 | 100% 一致 | 待 T8 回填 | 同上 |
| 白名单安全 | ≥100 条越权/注入/多语句样本拦截率 | 100% 拦截，0 条触达执行器 | 待 T8 回填 | 工程测试（不适用业务数据源） |
| 熔断降级 | 无 LLM Key / 模拟超时下的响应时间与可用性 | 超时阈值内降级到确定性指标模板，返回口径引用 | 待 T8 回填 | 同上 |
| 资源预算 | `docker stats` 峰值与 `OOMKilled` 状态 | 7 容器限额合计 = 10.0 GiB；`OOMKilled=false` | 待 T8 回填 | 工程运行观测 |

## 6. AI：白名单 Text2SQL 与限源 RAG

- **仅限 3 张白名单表**：`ads_portfolio_risk_d`、`dws_risk_segment_d`、`ads_recon_check_d`。
- **RAG 限源**：只检索三份受控文档——`docs/bank_risk_metrics.md`（`[METRIC-001]`~`[METRIC-012]`）、`docs/risk_anomaly_cases.md`（`[CASE-001]`~`[CASE-006]`）、`docs/data_governance_rules.md`（`[GOV-...]`）。指标公式与列映射只能取自指标字典；案例与治理规则仅辅助解释，不可成为表/列或公式的依据。
- **执行前多层护栏**：`sqlglot` AST 解析 → 单条 `SELECT` → 表白名单与列白名单 → 禁用危险函数/系统表/多语句/`INTO`/无边界笛卡尔积 → 强制 `LIMIT ≤ 500` → PostgreSQL 只读账号（仅授予 3 表 `SELECT`）+ `statement_timeout`（≤ 5s）。
- **无 Key / 超时熔断降级**：外部 LLM 未配置 Key 或调用超过阈值时，立即切换为基于 `[METRIC-xxx]`、受控同义词与确定性 SQL 模板的本地解析；无法可靠匹配时返回候选指标与澄清提示，**绝不绕过 AST 执行自由 SQL**。

## 7. 运行

### T0 当前可执行（仓库与文档基线检查）

```powershell
git status --short --branch
git check-ignore -v .env demo.pem warehouse_hdfs/a.parquet chroma_db/x node_modules/a dist/a metastore_db/a derby.log raw.csv package.whl
```

### 后续阶段目标命令（接口契约，随 T1–T8 落地生效）

```powershell
# T1 起：构建并启动 7 容器（compose 文件规划位于 docker/docker-compose.yml）
docker compose -f docker/docker-compose.yml up -d --build

# T2–T5：生成/导入数据、执行幂等 ETL 与六维质量门禁
./scripts/run_pipeline.sh -BatchId 20261230-01

# T6–T7：API 测试与前端构建/冒烟
pytest -q
# 浏览器访问 http://127.0.0.1:8081；API 文档 http://127.0.0.1:8001/docs
```

环境变量通过本地 `.env`（已被 `.gitignore` 拦截）注入，可参考未来提交的 `env.example`（不含真实口令）。严禁在运行中的 `fin-etl` 容器内手工 `pip install` / `apt install`；依赖必须固化在镜像构建阶段。

## 8. 局限

1. **数据代表性**：Home Credit 为脱敏公开竞赛数据（或 Schema 对齐仿真数据），不含真实银行全量产品、地域监管细则与实时反欺诈流，结果不可直接外推生产风控效果。
2. **标签外推**：`application` 风险标签以 `TARGET` 代理不良违约，未覆盖银行内部账龄、滚动率与核销口径的全生命周期。
3. **单机非高可用**：HBase Standalone（内置 ZK）、内嵌 Derby Metastore、本地挂载 `warehouse_hdfs/` 与单机 Zeta/Spark 均为 MVP 单机形态，不承诺 HA、跨机容灾或 PB 级扩展。
4. **Text2SQL 能力收敛**：P0 为保证只读与口径准确，主要支持白名单表内筛选、聚合、分组与排序（复杂跨表自由 JOIN/子查询在严格 AST 规则下可被拒绝）；这是安全边界而非缺陷。
5. **RAG 非开放问答**：检索仅限三份项目文档；超出指标/案例/规则范围的问题会被拒答或引导至已支持清单。
6. **资源预算紧约束**：10.0 GiB 为硬上限，批处理阶段必须串行调度并限制 JVM/Spark 内存；超大规模参数需下调批大小而非追加内存。

## 9. 开源合规与致谢

### Apache SeaTunnel 专项致谢

本项目核心多源数据采集引擎使用 **Apache SeaTunnel**（通过其 **Zeta** 引擎执行批处理同步）。

- 项目主页：<https://seatunnel.apache.org/>
- 源码仓库：<https://github.com/apache/seatunnel>
- 开源许可证：**Apache License, Version 2.0（Apache-2.0）**，许可证全文见 <https://www.apache.org/licenses/LICENSE-2.0>。
- 致谢：感谢 Apache SeaTunnel 社区及贡献者提供的多源数据集成框架。本项目遵循 Apache-2.0 的声明与 NOTICE 保留要求；若对 SeaTunnel 源码或连接器进行修改，将在对应目录与发布说明中显著标注修改内容。

### 其他依赖与数据来源说明

- 计划使用的主要开源组件包括 Apache Spark / PySpark（Apache-2.0）、Apache HBase（Apache-2.0）、PostgreSQL（PostgreSQL License）、MongoDB Community Server（SSPL，仅作未修改的独立服务容器运行，应用侧不链接服务端代码）、SQL Server 容器镜像（遵循 Microsoft 对应容器许可条款）、FastAPI / Pydantic / sqlglot（MIT 或对应开源许可）、Vue 3（MIT）、Nginx（BSD 2-Clause）。各组件版权归原权利人所有。
- 数据集：Kaggle **Home Credit Default Risk**（Home Credit Group 发布的公开脱敏信贷数据）。数据许可独立于软件 Apache-2.0 许可，使用与再分发须遵守 Kaggle 对应数据条款；本地确定性仿真数据为本项目代码生成产物，不冒充 Kaggle 原始样本。
