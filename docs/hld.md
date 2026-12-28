# FinRisk-BigData-Platform 高层设计（HLD）

- 文档版本：`v0.1.0-T0`（基线冻结稿）
- 适用工期：`2026-12-28` ~ `2027-01-04`（T0–T9）
- 架构性质：单机 Docker 10.0 GiB 硬预算内的银行零售信贷风控与监管对账 MVP
- 数据标签声明：本文出现的端口、内存、表名与阈值为工程设计参数；所有业务数值示例均标记为**模拟示例**，不代表真实银行或已完成的实测结果。

---

## 1. 设计目标与不可妥协红线

### 1.1 核心目标

1. 用 **Apache SeaTunnel（Zeta 引擎）**完成多源批量采集，统一进入可追溯的原始快照层。
2. 用固化在 `fin-etl` 镜像内的 **Java 17 + PySpark 3.5.3** 完成 DWD 清洗、防扇出汇总、DWS/ADS 加工与 HBase 画像宽表写入。
3. 用 **Shell 幂等脚本 + PostgreSQL `gov_etl_runs`** 替代外部调度器，具备批次状态机、断点审计、原子发布与 Last-Good 回退。
4. 用 **24 条六维数据治理规则**守住发布红线：P0 规则失败必须返回 **Exit Code 2**，阻断新数据发布并保留上一成功版本。
5. 用 **FastAPI + 3 张白名单 ADS/DWS 汇总表 + 限源 RAG + `sqlglot` AST** 提供安全的自然语言查数；无 Key、模型超时或解析不确定时确定性降级。

### 1.2 架构红线

| 编号 | 红线 | 工程落地与核验方式 |
| --- | --- | --- |
| AR-01 | 7 个容器限额之和严格等于 10.0 GiB，不修改 `.wslconfig` | Compose 每个服务显式设置 `mem_limit`；脚本解析 Compose 配置核对总和 = `10.0 GiB` |
| AR-02 | 严禁第 8 个常驻容器 | 不引入独立 HDFS NameNode/DataNode、ZooKeeper、Redis、Mage、DolphinScheduler、Elasticsearch 或独立向量库容器 |
| AR-03 | 所有发布的宿主端口绑定 `127.0.0.1` 且使用指定非默认端口 | `ports:` 每项写成 `"127.0.0.1:<host>:<container>"`；T1/T8 用脚本检查 `docker port` 输出不含 `0.0.0.0` 或 `[::]` |
| AR-04 | `fin-etl` 固化 Java 17 + SeaTunnel Zeta + PySpark 3.5.3 | 镜像构建阶段（含多阶段 Maven 构建，若启用 OPT-1）完成安装与校验；运行时严禁手工 `apt/pip install` |
| AR-05 | 调度只用 Shell 幂等脚本 + PG `gov_etl_runs` | 统一入口 `scripts/run_pipeline.sh`（兼容 Linux Shell 与 Windows 宿主封装调用），状态写入 `gov_etl_runs` |
| AR-06 | 数据诚实标签不可缺失或篡改 | 全链路携带 `data_origin` 与 `evidence_label`（`实测`/`模拟`），落库、日志、API、UI、报告一致 |
| AR-07 | Text2SQL 只读、白名单、限源 | 仅 3 张聚合表、RAG 仅 3 份指定文档、`sqlglot` AST 拦截 + DB 只读角色 + 超时与行数上限 + 熔断降级 |

---

## 2. 全栈逻辑架构图

```mermaid
flowchart LR
    subgraph EXT["外部/本地输入（只读挂载或内网写入）"]
        CSV["本地 Kaggle Home Credit CSV（可选）<br/>application_train / bureau /<br/>previous_application / installments_payments"]
        SYN["T2 确定性仿真生成器<br/>seed=42（无 CSV 时启用）"]
    end

    subgraph SRC["多源生产/源端容器"]
        MSSQL["fin-mssql (2.0g)<br/>核心业务库：application /<br/>bureau / previous_application"]
        MONGO["fin-mongo (0.8g)<br/>渠道行为、申请事件文档"]
    end

    subgraph ETL["fin-etl (3.5g)｜Java 17 + SeaTunnel Zeta + PySpark 3.5.3"]
        ST["阶段 A：SeaTunnel Zeta<br/>批量采集 / 列映射 / 批次水印"]
        WH[("本地挂载数仓 /warehouse_hdfs<br/>Parquet ODS/DWD/DWS 快照<br/>（非独立 HDFS 集群）")]
        SP["阶段 B：PySpark 3.5.3<br/>清洗去重 / DWD 预聚合 /<br/>DWS 分群 / ADS 汇总 / 对账"]
        ORCH["Shell 幂等编排器<br/>批次锁 / 阶段串行 / 重试上限 / Exit Code"]
        ORCH --> ST
        ORCH --> SP
    end

    subgraph HBASE_C["fin-hbase (1.5g)｜Standalone + 内置 ZK"]
        HB["HBase 宽表画像<br/>risk:client_profile_snapshot<br/>（HBASE_HEAPSIZE=768M）"]
    end

    subgraph PG_C["fin-pg (0.7g)｜PostgreSQL"]
        META[("gov_etl_runs / gov_quality_results<br/>对账审计 / 数据集清单")]
        MART[("risk_mart Schema<br/>ads_portfolio_risk_d<br/>dws_risk_segment_d<br/>ads_recon_check_d")]
    end

    subgraph API_C["fin-api (1.0g)｜Python FastAPI"]
        API["REST API：总览 / 分群 / 对账 / 血缘"]
        RAG["限源检索器（TF-IDF/BM25 + Chroma 本地索引）<br/>仅允许 3 份 docs + ref_id 元数据过滤"]
        T2S["Text2SQL 编排<br/>模板/可选 LLM → sqlglot AST → 超时执行"]
        FALL["熔断降级器<br/>无 Key / 超时 / 低置信 → 确定性指标模板"]
        CHROMA[("chroma_db/ 本地卷<br/>（挂载目录，非独立服务）")]
        RAG --- CHROMA
        API --> T2S
        T2S --> RAG
        T2S --> FALL
    end

    subgraph WEB_C["fin-web (0.5g)｜Nginx + Vue3"]
        NGX["Nginx（反向代理 /api/ → fin-api:8000）"]
        VUE["Vue3 风控与监管对账驾驶舱<br/>Text2SQL 控制台（SQL/引用/降级徽标）"]
        NGX --> VUE
    end

    DOCS[("受控文档语料<br/>bank_risk_metrics.md<br/>risk_anomaly_cases.md<br/>data_governance_rules.md")]

    CSV --> MSSQL
    SYN --> MSSQL
    SYN --> MONGO
    MSSQL -->|"JDBC Batch Source"| ST
    MONGO -->|"MongoDB Batch Source"| ST
    ST --> WH
    WH --> SP
    SP -->|"Staging 校验通过后原子切换"| MART
    SP -->|"画像快照异步旁路"| HB
    SP -->|"对账结果"| MART
    ORCH -->|"每次状态迁移、行数、退出码、规则 ID"| META
    META --> API
    MART -->|"只读账号 + statement_timeout ≤ 5s"| T2S
    MART --> API
    DOCS --> RAG
    VUE -->|"http://127.0.0.1:8081"| NGX
    NGX -->|"Compose 内网 http://fin-api:8000"| API
```

> **关于 `warehouse_hdfs/` 与 `metastore_db/` 的说明**：红线禁止第 8 个常驻容器，因此本项目不自建 HDFS NameNode/DataNode。`warehouse_hdfs/` 是挂载进 `fin-etl` 的本地/宿主目录命名（兼容后续离线迁移到真正 HDFS 的路径习惯），内部存放 Parquet 数据湖文件；Spark 使用内嵌 Derby 保存会话级/本地 Metastore（`metastore_db/`、`derby.log` 均已加入 `.gitignore`）。HBase Standalone 使用自身内置 ZK，不另起 ZK 容器。

---

## 3. 7 容器资源与端口分配表

### 3.1 硬分配表（Compose 必须逐项一致）

| 序号 | 服务名 / 容器名 | 镜像与核心组件 | `mem_limit`（GiB） | 关键 JVM / 缓存 / 进程参数 | 宿主端口绑定（全部 `127.0.0.1`） | 容器内端口 | 主要数据卷（容器内路径） |
| --- | --- | --- | ---: | --- | --- | --- | --- |
| 1 | `fin-pg` / `fin-pg` | PostgreSQL 16（ alpine 或 slim 固定小版本） | **0.7** | `shared_buffers=128MB`，`max_connections=40`，`work_mem=4MB`；避免大排序挤爆内存 | `127.0.0.1:5433` → `5432` | `5432` | `pgdata:/var/lib/postgresql/data` |
| 2 | `fin-mssql` / `fin-mssql` | Microsoft SQL Server 2022 Linux 容器（Developer/Express 按许可选择并锁定摘要） | **2.0** | `MSSQL_MEMORY_LIMIT_MB=1408`（预留非缓冲池开销），关闭非必要 Agent/功能 | `127.0.0.1:1434` → `1433` | `1433` | `mssql_data:/var/opt/mssql` |
| 3 | `fin-mongo` / `fin-mongo` | MongoDB 7（社区版） | **0.8** | 启动命令必须含 `--wiredTigerCacheSizeGB 0.25 --bind_ip_all`；关闭不必要诊断大缓存 | `127.0.0.1:27018` → `27017` | `27017` | `mongo_data:/data/db` |
| 4 | `fin-hbase` / `fin-hbase` | 自构建 JDK 17 基础 HBase 2.x Standalone 镜像（锁定版本） | **1.5** | `HBASE_HEAPSIZE=768M`；Standalone **内置 ZK**（`HBASE_MANAGES_ZK=true`，不映射 ZK 2181 到宿主）；`hbase.rest.port=8085`，Thrift 端口 `9090` | `127.0.0.1:16010` → `16010`；`127.0.0.1:9090` → `9090`；`127.0.0.1:8085` → `8085` | `16010`、`9090`、`8085`（内部 ZK 不发布） | `hbase_data:/opt/hbase-data` |
| 5 | `fin-etl` / `fin-etl` | 自构建固定镜像：**OpenJDK 17 + Apache SeaTunnel Zeta + PySpark 3.5.3**（Python 3.10/3.11 与 `pyspark==3.5.3` 锁定） | **3.5** | Zeta JVM 建议 `-Xms512m -Xmx1024m`；PySpark local 模式 `spark.driver.memory=1g`、`spark.sql.shuffle.partitions=8`；**SeaTunnel 与 Spark 串行执行并释放 JVM** | **无**（不声明 `ports`，仅 Compose 内网与 `docker exec` 触发） | 不对外发布（如临时 Spark UI 也只绑 `127.0.0.1` 或禁开） | `etl_warehouse:...` 或宿主目录 `./warehouse_hdfs` 挂载至 `/warehouse_hdfs`；`./seatunnel` 只读挂载配置 |
| 6 | `fin-api` / `fin-api` | Python 3.11 slim + FastAPI + Uvicorn + `sqlglot` + `psycopg` | **1.0** | Uvicorn `--workers 2`；轻量 TF-IDF/BM25 检索避免常驻大模型权重；DB 连接池上限 10；单次 SQL 超时 ≤ 5s | `127.0.0.1:8001` → `8000` | `8000` | `./docs` 只读挂载（语料）；`./chroma_db` 挂载至 `/app/chroma_db`（或容器卷） |
| 7 | `fin-web` / `fin-web` | 多阶段构建（Node 构建阶段 + Nginx stable-alpine 运行阶段） | **0.5** | 运行期仅 Nginx（2 worker 足够），不在容器内运行 Node/Vite dev server | `127.0.0.1:8081` → `80` | `80` | 静态产物内置镜像；Nginx 配置只读挂载 |
| — | **合计（7/7）** | **无第 8 个常驻容器** | **10.0 GiB** | **限额总和 = 10.0 GiB；常态 RSS 目标 < 8.5 GiB 以保留页缓存与瞬时余量** | **所有映射均为 `127.0.0.1:` 前缀** | — | — |

### 3.2 端口冲突与网络安全核验

- 避开前作默认端口：PG 用 `5433`（非 `5432`）、MSSQL 用 `1434`（非 `1433`）、Mongo 用 `27018`（非 `27017`）、API 用 `8001`（非 `8000`）、Web 用 `8081`（非默认 `80` 或前端 `5173`）。
- HBase 按指定宿主端口 `16010`、`9090`、`8085` 开放：分别对应 Master Web UI（16010）、Thrift（9090）与配置为 8085 的 REST 网关（8085）。若选用基础镜像对 8085 默认角色不同，必须在 HBase 配置中显式固定 `hbase.rest.port=8085`，并在 T1 冒烟脚本验证端口职责与连通性，避免“端口映射了但服务未监听”。
- Compose 网络采用单一 bridge 网络（如 `fin_net`）；容器间通过服务名互访（例如 `fin-api:8000`、`fin-pg:5432`）。数据库口令只从 `.env` 注入，`config` 文件中不硬编码明文生产口令。
- 验收脚本执行 `docker ps --format '{{.Names}} {{.Ports}}'`：任何非 `127.0.0.1` 的宿主绑定均判定失败并阻断后续验收。

### 3.3 10.0 GiB 预算下的内存治理策略

1. **计算与采集分时复用**：Shell 编排器先运行 SeaTunnel 批同步，确认 JVM 退出后再启动 PySpark 作业；禁止在同一 `fin-etl` 内无上限并行跑多个 Spark Session。
2. **小 Shuffle 面**：MVP 默认 `spark.sql.shuffle.partitions=8`、小批文件合并（目标单文件 64–128MB），防止小文件过多撑爆 Driver。
3. **不在 API 容器跑大模型**：`fin-api` 仅 1.0 GiB，RAG 向量检索使用文档标题/编号/关键词的轻量 TF-IDF（纯 Python/NumPy 或本地持久索引），外部 LLM（若配置）只通过 HTTPS 调用，不在容器内加载 LLM 权重。
4. **不改宿主机 WSL 配置**：严格遵守“不修改 `.wslconfig`”；遇到内存压力优先降低批大小、并行度、连接数与 JVM 堆参数，不通过扩大宿主虚拟内存绕过架构约束。

---

## 4. 多源职责与数据模型映射

### 4.1 源系统与主题域

| 存储/来源 | 承载内容 | 粒度与关键字段 | 来源标签说明 |
| --- | --- | --- | --- |
| Kaggle CSV（若本地存在） | `application_train`（文档统称 `application`）、`bureau`、`previous_application`、`installments_payments` | 以 `SK_ID_CURR`（申请客户）、`SK_ID_BUREAU`（征信账户）、`SK_ID_PREV`（历史申请）关联；分期按 `SK_ID_PREV`/`SK_ID_CURR` 关联 | 文件哈希核验通过后标 `KAGGLE_HOME_CREDIT` + `实测` |
| T2 仿真生成器（无 CSV 时） | 严格对齐上述 4 表 Schema 的同名字段、类型与主外键关系 | 默认建议规模：申请 5 万户、征信约 25 万条、历史申请约 15 万条、分期约 60 万条（可用参数缩放，seed 固定 42） | `SYNTHETIC_HOME_CREDIT_SEED42` + `模拟` |
| `fin-mssql` | 零售信贷核心业务结构化数据：申请合同主表、外部征信快照表、历史申请合同表（含模拟导入的原始批次） | `application`：`SK_ID_CURR`；`bureau`：`SK_ID_BUREAU`；`previous_application`：`SK_ID_PREV` | 继承导入批次 `batch_id` 的数据源标签 |
| `fin-mongo` | 渠道行为/进件事件文档（如设备渠道、预审批事件、资料补全状态），作为补充行为源与治理追踪源 | 文档主键 `_id` + 业务键 `event_id`，关联键 `SK_ID_CURR`（仅在内网明细层使用，**绝不进入白名单表**） | 与主批次绑定；仿真事件一律标 `模拟` |
| `warehouse_hdfs/`（本地 Parquet 湖） | ODS 原始不可变快照（按 `dt`/`batch_id` 分区）、DWD 去重清洗明细、客户级预聚合中间表 | ODS 保留原始字段 + `batch_id` + `_source_file_hash`；DWD 一客户一行画像宽表 | Parquet 元数据列携带 `data_origin`、`evidence_label` |
| `fin-hbase` | 客户级历史画像/风险标签快照宽表（供内部明细画像核验与演示，不供 Text2SQL 直连） | 表 `risk:client_profile_snapshot`，RowKey = `salt_bucket(0..15) + ":" + SK_ID_CURR`，列族 `cf`（信用、逾期、历史申请摘要） | 每行写 `cf:batch_id`、`cf:data_origin`、`cf:evidence_label` |
| `fin-pg` | 治理元数据、质量与对账结果、`gov_etl_runs`、DWS/ADS 汇总服务表 | 详见 4.2 与 `bank_risk_metrics.md` | 所有业务汇总表强制带 `data_origin`、`evidence_label`、`as_of_ts` |

### 4.2 `gov_etl_runs` 批次账本（PG 元数据核心表）

| 字段 | 类型 | 含义与约束 |
| --- | --- | --- |
| `run_id` | UUID / VARCHAR(36) PK | 单次执行唯一标识 |
| `batch_id` | VARCHAR(64) NOT NULL | 业务批次号；与 `job_name` 组成幂等唯一约束 `UNIQUE(batch_id, job_name)` 或配合尝试序号版本化（具体在 T5 落 DDL，严禁同一成功批次重复发布） |
| `job_name` | VARCHAR(64) NOT NULL | 如 `seed_source`、`seatunnel_ingest`、`spark_dwd`、`spark_ads`、`quality_gate`、`publish_pg` |
| `data_origin` | VARCHAR(64) NOT NULL | `KAGGLE_HOME_CREDIT` 或 `SYNTHETIC_HOME_CREDIT_SEED42`（枚举外值直接拒绝写入） |
| `evidence_label` | VARCHAR(16) NOT NULL | `实测` 或 `模拟`；由 `data_origin` 自动映射校验，禁止人工任意组合 |
| `status` | VARCHAR(24) NOT NULL | `PENDING`、`RUNNING`、`SUCCEEDED`、`FAILED`、`QUALITY_BLOCKED`、`DEGRADED` |
| `exit_code` | INTEGER | 0 成功；1 程序/基础设施异常；**2 治理红线阻断** |
| `rows_read` / `rows_written` | BIGINT | 阶段读写行数 |
| `source_watermark` / `target_watermark` | VARCHAR(64) / TIMESTAMPTZ | 源端水位与目标快照时间 |
| `quality_status` | VARCHAR(16) | `PASS`、`WARN`、`BLOCKED` |
| `failed_rule_ids` | JSONB | 失败规则 ID 数组，如 `["GOV-CON-003"]` |
| `image_digest` / `config_hash` | VARCHAR(128) | 镜像摘要与作业配置哈希，保证可复现 |
| `started_at` / `finished_at` | TIMESTAMPTZ | 审计起止时间（统一 UTC 存储，展示层转 `Asia/Shanghai`） |
| `error_summary` | TEXT | 脱敏错误摘要（禁止写入密码、连接串口令或客户明细 PII） |

**幂等状态机**：`PENDING → RUNNING → SUCCEEDED` 为成功路径；`RUNNING → FAILED` 可进入限定次数重试；`RUNNING → QUALITY_BLOCKED` 为质量门禁硬阻断，不得自动重试发布。同一 `(batch_id, stage_name, input_manifest_hash)` 已成功时直接跳过计算并返回 0（幂等命中），只有显式 `--force-rebuild` 才在 Staging 重算并走同一质量门禁。

---

## 5. 端到端数据流设计

### 5.1 主链路阶段（严格串行边界）

| 阶段 | 执行者 | 输入 → 输出 | 核心处理与正确性保证 | 成功判据 |
| --- | --- | --- | --- | --- |
| S0 环境/源准备 | T1/T2 脚本 + 一次性引导任务（在现有容器内执行，不增容器） | 本地 CSV 或 `seed=42` 仿真数据 → MSSQL 三张业务表 + Mongo 事件集合 + 分期批次源表/Parquet 暂存 | `application`、`bureau`、`previous_application` 写入 MSSQL；`installments_payments` 规模较大可作为结构化批次文件经 SeaTunnel 文件/JDBC 源进入 ODS（T3 定稿具体 Source 类型并在 DAG 验收，保证四表均由 SeaTunnel 或统一受控批次读取）。若四表全部入 MSSQL 更利于统一 JDBC 核验，推荐 T3 将**四张主表全部引导入 MSSQL**，Mongo 存补充渠道事件 | 源端行数、哈希清单写入 manifest；标签落盘 |
| S1 多源采集 | SeaTunnel Zeta（`seatunnel/`） | MSSQL 四表 + Mongo 事件集合 → `warehouse_hdfs/ods/<table>/batch_id=...` Parquet | 显式 Schema（字段名、类型、精度），抽取带 `batch_id` 过滤；写临时目录 `_tmp/<run_id>`，完成后原子 rename；失败清理临时目录 | SeaTunnel 退出码 0；ODS 文件非空；manifest 行数与源端一致 |
| S2 DWD 清洗 | PySpark 3.5.3（`spark-jobs/`） | ODS Parquet → DWD Parquet | 主键去重；`DAYS_EMPLOYED=365243` 转 `NULL` 并置 `employment_sentinel_flag=1`；极端值只加标记不静默篡改；枚举标准化；客户级预聚合征信/历史申请/分期指标后再与 `application` 1:1 关联 | 四表 DWD 主键唯一；`SUM(AMT_CREDIT)` 相对去重后主表无异常放大（防扇出断言） |
| S3 DWS/ADS 与画像 | PySpark 3.5.3 | DWD → DWS 分群汇总、ADS 组合汇总、对账汇总；画像宽表旁路写 HBase | 严格按 `bank_risk_metrics.md` 12 项公式计算；分群单元 `apply_cnt < 50` 合并/抑制；先写 PG Staging 表 | DWD/DWS/ADS 对账差异在阈值内；白名单 3 表 Schema 与字典一致 |
| S4 六维治理门禁 | `governance/` + `scripts/check_quality.py` | Staging 表 + ODS/DWD 指标 + `gov_etl_runs` → `gov_quality_results` | 24 条规则逐项计算并落证据；任一 P0 失败即返回 **Exit Code 2** | 全 P0 通过（允许 P1 告警但标记 `DEGRADED`）后才可进入 S5 |
| S5 原子发布 | SQL 事务 / PG 存储过程（Shell 调用 `psql`） | Staging 表 → `risk_mart` 3 张生产白名单表 | 在单个事务内校验 Staging 分区行数、`TRUNCATE`/DELETE 当前目标分区 + INSERT 新结果（或按 `stat_date` 原子 UPSERT 集合替换）；提交后才更新 Last-Good 指针 | 事务提交成功；`gov_etl_runs` 标 `SUCCEEDED`；保留旧分区可回滚 |
| S6 查询与展示 | FastAPI + Vue3 | PG 白名单表 + 限源文档 → REST JSON / Web 页面 | 所有响应带 `data_origin`、`evidence_label`、`as_of_ts`、`stale` 标志；Text2SQL 经过 AST 与只读事务双保险 | 前端主链路冒烟通过；无未授权明细字段 |

### 5.2 HBase 与 PG 的职责边界

- **PG 是白名单查询与治理账本唯一事实源**：Text2SQL 和驾驶舱聚合图表只查 PG `risk_mart` 的 3 张白名单表；审计接口可查 `gov_etl_runs` 与质量汇总（不开放给 Text2SQL SQL 执行器）。
- **HBase 是明细画像快照旁路**：用于展示/验证 HBase 宽表存储能力、客户级风险快照回溯与 NoSQL 横向扩展认知。**HBase 不可用时，S2–S5 的批处理与 Text2SQL 主链路不得被拖死**（见降级矩阵）。
- **Mongo 不直接暴露给前端或 Text2SQL**：原始事件含 `SK_ID_CURR`，只能在 ETL 内部聚合为计数/渠道占比后进入白名单汇总。

---

## 6. FastAPI 与白名单 Text2SQL 详细安全链

### 6.1 三层护栏与两次熔断

```text
用户自然语言问题
   │
   ▼
[1] 输入与意图预检：长度限制（≤ 500 字符）/ 危险指令模式初筛 / 敏感明细词拦截（身份证、手机号、客户ID、姓名等）
   │
   ▼
[2] 限源 RAG 检索：
     - 白名单文档集合仅 {bank_risk_metrics.md, risk_anomaly_cases.md, data_governance_rules.md}
     - 元数据硬过滤 source_path ∈ 上述 3 路径；检索块必须携带合法 ref_id
     - 公式与表/列映射只采信 bank_risk_metrics.md 中的 [METRIC-001]~[METRIC-012]
     - CASE/GOV 块只进入“解释/排障上下文”，绝不作为新增表或列的依据
   │
   ▼
[3] SQL 候选生成（双路）：
     - 优先路 A（确定性模板）：识别 metric_id / 指标别名 + 时间范围 + 受控 segment_type + 排序 TopN，套参数化模板
     - 可选路 B（外部 LLM）：仅在配置了有效 API Key 时启用；超时阈值 8s；System Prompt 只注入命中的白名单 Schema 与指标块
   │  （无 Key、网络异常、HTTP 429/5xx、超过 8s、返回非 SQL/低置信）→ 熔断：立即回到路 A
   ▼
[4] sqlglot AST 静态拦截（任何来源 SQL 都必须过同一检查，不允许“模板免审”）：
     - 只允许解析为 1 条语句，根节点必须是 SELECT（无多语句、无分号拼接绕过）
     - 禁止 INSERT/UPDATE/DELETE/MERGE/DDL/GRANT/COPY/INTO/事务控制语句
     - 禁止 CTE 影子表名覆盖白名单；禁止访问 information_schema / pg_catalog / pg_stat_* / 任何非白名单 Schema 表
     - 表集合 ⊆ {ads_portfolio_risk_d, dws_risk_segment_d, ads_recon_check_d}；列集合 ⊆ 对应 Schema 字典列
     - 禁止 SELECT *（COUNT(*) 例外）；禁止高危函数（pg_sleep、dblink*、set_config、lo_*、xp_*、into outfile 等）及未知 UDF
     - P0 限制为单表白名单查询（默认禁 JOIN/相关子查询以防笛卡尔积与隐式越界；白名单外子查询一律拒绝）
     - 强制 LIMIT：无 LIMIT 自动追加 200，已有 LIMIT 若 > 500 则改写为 500 或拒绝（统一策略：封顶 500 并在响应注明）
   │
   ▼
[5] 数据库侧最小权限与超时执行：
     - 独立 PG 角色 risk_ro：仅 CONNECT + USAGE ON SCHEMA risk_mart + SELECT ON 3 张白名单表；REVOKE 其他所有表
     - 连接会话：default_transaction_read_only=on、statement_timeout=5000ms、lock_timeout=2000ms、idle_in_transaction_session_timeout=5000ms
     - 使用参数绑定传值（stat_date、segment_value 等），禁止字符串拼接用户原输入
     - 返回行数硬截断 ≤ 500，响应中不含物理执行计划敏感信息
   │  若 DB 超时 / AST 误判异常 / 返回异常 → 熔断：不自动重试慢 SQL；返回只读模板推荐或明确 422/504 错误
   ▼
返回：answer_summary + sql + rows（≤500） + metric_refs + rag_sources（ref_id/文档路径） + guard_status + fallback_used + data_origin + evidence_label + as_of_ts
```

### 6.2 指标与检索一致性约束

- RAG 回答涉及数值口径时，必须引用 `[METRIC-001]`~`[METRIC-012]` 中至少一个 ID；涉及异常解释可引用 `[CASE-001]`~`[CASE-006]`；涉及阻断原因可引用 `[GOV-...]` 规则编号。
- 若检索结果只命中 `CASE` 或 `GOV` 文档而未命中指标字典中的口径，**不得**自行编造公式拼 SQL，只能返回治理/案例说明或引导用户选择指标。
- `recon_diff_rate`（`[METRIC-012]`）只在 `ads_portfolio_risk_d` 与对账明细聚合语义中可用，不支持在 `dws_risk_segment_d` 中按人群分群（因为链路对账差异不具备客群归属）。AST/模板路由必须在字段白名单层挡住跨表误用。

---

## 7. 降级矩阵与故障边界（Degradation Boundaries）

**总原则**：降级只降低“新鲜度、丰富度或自然语言自由度”，绝不降低“数据真实性标注、只读安全、质量红线与账本可审计性”。任何降级状态都必须在 API/UI 显著展示原因和数据截止时间 `as_of_ts`。

| 故障/异常场景 | 检测信号 | 对主链路影响 | 降级策略与保留能力 | 退出码 / HTTP / 状态标识 |
| --- | --- | --- | --- | --- |
| 原始 Kaggle CSV 不存在 | 文件预检 `Test-Path` 失败 | 无真实源文件可用 | 自动启用 T2 `seed=42` 确定性仿真生成器；全流程日志与 UI 标 `SYNTHETIC_HOME_CREDIT_SEED42` / `模拟`，**禁止标 `实测`** | 主流程 Exit `0`（若仿真成功）；`data_mode=SIMULATED` |
| MSSQL 暂不可达 | 健康检查 / JDBC 连接超时 | 核心业务源无法抽取 | 停止新批次采集；不生成伪造“最新”数据；驾驶舱继续读取 PG 上一成功版本（Last-Good），顶部横幅显示“数据截至 `<as_of_ts>`，源端暂不可达” | 编排脚本 Exit `1`；API 查询 `200` 但 `stale=true`，写操作/触发新批次返回 `503` |
| Mongo 渠道事件源不可用 | Mongo ping 超时 / SeaTunnel Mongo Source 失败 | 补充渠道行为缺失，主信贷四表不受影响 | 批次支持显式 `--core-only` 降级：跳过 Mongo 富化，渠道相关扩展维度记 `NULL`/“未采集（降级）”，治理状态记 `DEGRADED`；监管核心笔数金额对账仍照常严格校验，绝不把缺失渠道数据当 0 差异 | 核心模式成功 Exit `0` 且 `status=DEGRADED`；未声明 `--core-only` 时失败 Exit `1` |
| SeaTunnel Zeta 作业失败或 OOM | 非零返回码 / 超时 | ODS 新快照不完整 | 临时目录隔离，不切换 ODS `_SUCCESS` 标记；记录 `gov_etl_runs=FAILED`；按最多 2 次指数退避重试，仍失败则保留 Last-Good；排查是否批过大，只允许调小批次，不在容器内临时装包 | Exit `1`（非质量脏数据阻断） |
| PySpark Driver OOM / 执行异常 | Spark 非零退出码、OOM 日志 | DWD/ADS 计算中断 | 清理未完成 Staging 分区；缩小单批或 shuffle 分区参数后重跑（配置哈希改变则重算）；旧 `risk_mart` 生产分区保持可读 | Exit `1` |
| HBase 不可用（进程重启/堆压力） | Thrift 9090 / REST 8085 连接失败、HBase API 超时 | 客户画像快照旁路写入失败 | 画像写入采用“独立可重放旁路队列（本地落盘 Parquet/JSONL 待同步目录）”：PG 白名单汇总与 Text2SQL **照常发布**；画像同步标记 `DEGRADED`，HBase 恢复后按批次幂等补写（RowKey + 批次版本覆盖） | 主链路 Exit `0`（HBase 旁路记录告警）；画像查询接口返回 `503` 或缓存快照并注明时间 |
| P0 数据质量规则失败（如主键重复、跨源金额差异超容差、伪造标签） | `check_quality.py` 汇总命中 P0 | 新数据不可信 | **立即阻断 Staging → Production 原子发布**；旧生产表与 Last-Good 指标完全不受影响；前端展示阻断规则 ID 与对应对账差异，不展示未过门禁的新指标 | **脚本精确 Exit Code `2`**；`gov_etl_runs.status=QUALITY_BLOCKED`、`exit_code=2` |
| P1 质量预警（如时延接近 SLA、非核心分布漂移提示） | P1 规则超阈值但 P0 全过 | 数据可用但需谨慎解读 | 允许发布但 `quality_status=WARN` / 运行状态 `DEGRADED`，API 与 UI 展示质量提示与命中规则 ID | 脚本 Exit `0`，日志注明 `WARN` |
| LLM 未配置 API Key | 环境变量为空 / 未授权 | 无大模型生成能力 | 直接启用确定性“指标 ID/同义词 → 参数化模板”解析，不发起外部网络调用 | HTTP `200`（成功匹配模板）或 `200` + 候选指标引导；`fallback_used=true`、`fallback_reason=NO_API_KEY` |
| LLM 超时 / 429 / 5xx / 返回非法文本 | 调用超过 8s 或异常响应 | 自由自然语言生成失败 | 单次熔断（本请求不重试拖长等待），转入模板解析；模板仍不匹配时返回已支持的 12 项指标与示例问法，不执行任何未过 AST 的原始文本 | HTTP `200`（降级成功）或 `422`（无法安全生成 SQL，附指标候选） |
| SQL 未通过 `sqlglot` AST / 越权表列 / 多语句 / 超时 | AST 校验失败或 PG `statement_timeout` 触发 | 请求被拒绝或取消 | 绝不执行原 SQL 或放宽权限重试；返回安全错误码、命中的拦截原因类别及合规示例；PG 连接池回滚并确认只读会话复位 | 策略拒绝 HTTP `422`（或 `403`）；DB 超时 HTTP `504`；均在响应中附 `guard_status` |
| `fin-api` 重启或 RAG 索引未构建 | `/health` 失败 / Chroma 目录为空 | 查询与 AI 暂不可用 | 索引可由 3 份 docs 在启动时幂等重建（内存 TF-IDF 词典，秒级完成，无需外部模型下载）；PG 直接指标卡片接口优先于 AI 接口恢复 | 未就绪 `/ready` 返回 `503`；恢复后 `200` |
| Docker 宿主内存逼近压力（`docker stats` 超阈值） | 内存使用连续 > 9.2 GiB 或出现 Swap 抖动 | 容器有 OOM Kill 风险 | 停止并行手动任务，串行化 ETL；下调 Spark 并行度与批大小；严禁临时调高容器限额突破 10.0 GiB 总和；若某容器 OOM 重启，编排器先检查 PG/HBase 健康再继续或安全终止 | 编排器健康门检查失败 Exit `1`；T8 故障演练记录证据 |

---

## 8. 可观测性、审计与可复现性

1. **结构化日志字段**：每条 ETL/治理日志固定 JSON 字段 `ts`（ISO-8601 带时区）、`level`、`batch_id`、`run_id`、`stage`、`data_origin`、`evidence_label`、`rows_in`、`rows_out`、`exit_code`、`msg`。日志写入挂载的 `./logs/`，已被 `.gitignore` 忽略；需提交的验收摘要写入 `docs/acceptance_report.md`（脱敏、无密码）。
2. **三处一致核验**：同一指标值在 PG 查询、API JSON 与前端展示中一致；同一数据源标签在日志、数据库列、API 响应、页面徽标与最终 README 结果表中一致。
3. **时间与水位**：数据库时间统一 UTC，页面默认显示 `Asia/Shanghai`；`stat_date` 为业务观察日，不等同于容器运行时间，防止跨午夜重跑错分分区。
4. **血缘最小闭环**：`源文件 SHA-256/源表快照水位 → batch_id → SeaTunnel job id → Spark application id → gov_etl_runs.run_id → 规则结果/对账批次 → risk_mart.stat_date` 全链可查。

---

## 9. 设计自检清单（T0 冻结核对）

- [x] 容器数量恰为 7，内存限额 `0.7+2.0+0.8+1.5+3.5+1.0+0.5 = 10.0 GiB`。
- [x] 所有宿主端口均绑定 `127.0.0.1`，且避开 PG `5432`、MSSQL `1433`、Mongo `27017`、API `8000` 等前作默认端口。
- [x] `fin-mongo` 明确 `--wiredTigerCacheSizeGB 0.25`；`fin-hbase` 明确 Standalone 内置 ZK 与 `HBASE_HEAPSIZE=768M`。
- [x] `fin-etl` 明确 Java 17 + SeaTunnel Zeta + PySpark 3.5.3 镜像固化、禁止运行期手工装包，采算串行。
- [x] 核心采集使用 Apache SeaTunnel（Apache-2.0）并在 README 规范致谢；调度仅 Shell + `gov_etl_runs`。
- [x] 白名单 Text2SQL 限定 3 张脱敏 ADS/DWS 汇总表、RAG 限 3 份文档、`sqlglot` AST 只读拦截及无 Key/超时熔断降级闭环。
- [x] Home Credit 四表 Schema 与无 CSV 时 `seed=42` 确定性仿真方案、日志与文档「实测/模拟」标签口径明确。
