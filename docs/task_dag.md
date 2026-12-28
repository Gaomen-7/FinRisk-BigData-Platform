# FinRisk-BigData-Platform 任务 DAG、逐日排期与硬验收标准

- 版本：`v0.1.0-T0`
- 工期：`2026-12-28` ~ `2027-01-04`（共 8 个自然日；P0 编号为 T0–T9 共 10 个任务节点）
- 标签约定：本文所有“验收通过”均是工程检查项；涉及金融业务数值时必须在结果旁标注数据源标签与 **`实测`**（Kaggle 原始脱敏 CSV）或 **`模拟`**（`seed=42` 仿真生成器）。

---

## 1. 排期映射原则（8 天容纳 T0–T9）

10 个 P0 任务分布在 8 个自然日内，采用两处**有边界的并行**压缩工期，绝不压缩质量门禁与最终验收：

1. **第 2 天（12-29）并行 `T1 ∥ T2`**：T1 只做容器/网络/镜像底座；T2 使用宿主 Python 编写 Schema 契约与确定性生成器、本地单测 Schema/外键/哈希，不依赖 T1 容器已启动。两者汇合后才允许进入 T3。
2. **第 7 天（01-03）并行 `T7 ∥ T8-测试资产编写`**：T7 开发 Vue3 页面与 Nginx 联调；T8 的安全模糊测试用例、质量故障注入脚本与资源检查脚本基于已冻结的 T5/T6 契约并行编写，但 **T8 正式验收门必须在 T7 完成后执行**，通过后才进入 T9 封版。
3. 其他主线严格串行：`T0 → (T1, T2) → T3 → T4 → T5 → T6 → T7 → T8 → T9`。

---

## 2. 任务依赖图（Mermaid）

```mermaid
flowchart TD
    T0["T0｜12-28（D1）<br/>仓库骨架 / .gitignore / 5 份设计文档 / README / main 提交"]
    T1["T1｜12-29（D2-A）<br/>7 容器 Compose / 10.0 GiB 限额 / 127.0.0.1 端口 /<br/>fin-etl Java17+Zeta+PySpark3.5.3 固化镜像"]
    T2["T2｜12-29（D2-B）<br/>Home Credit 4 表 Schema 契约 /<br/>seed=42 确定性仿真生成器与标签协议"]
    T3["T3｜12-30（D3）<br/>源端引导入 MSSQL/Mongo / SeaTunnel Zeta 多源采集 /<br/>ODS Parquet 快照与批次 Manifest"]
    T4["T4｜12-31（D4）<br/>PySpark DWD 清洗与防扇出预聚合 /<br/>DWS/ADS 3 张白名单表 + HBase 画像快照"]
    T5["T5｜01-01（D5）<br/>24 条六维治理规则自动化 / Exit Code 2 阻断 /<br/>监管对账 / gov_etl_runs / Shell 幂等与原子发布"]
    T6["T6｜01-02（D6）<br/>FastAPI 指标与对账接口 / 白名单 Text2SQL /<br/>限源 RAG + sqlglot AST + 无Key/超时熔断降级"]
    T7["T7｜01-03（D7-A）<br/>Vue3 + Nginx 风控与监管驾驶舱 /<br/>Text2SQL 透明化交互与全链路联调"]
    T8W["T8 准备｜01-03（D7-B，非独立放行门）<br/>编写攻击样本、故障注入、内存与端口审计脚本"]
    T8["T8｜01-03 收尾～01-04 上午（D7-D8 验收门）<br/>端到端 / 幂等 / Exit2 阻断 / 越权 fuzz /<br/>降级 / 内存与网络红线综合验收 + 证据报告"]
    T9["T9｜01-04（D8）<br/>README 结果回填（实测/模拟标签）/ 合规复核 /<br/>全量回归 / 提交推送 main / 版本封版"]

    T0 --> T1
    T0 --> T2
    T1 --> T3
    T2 --> T3
    T3 --> T4
    T4 --> T5
    T5 --> T6
    T6 --> T7
    T6 --> T8W
    T7 --> T8
    T8W --> T8
    T8 --> T9

    OPT1["OPT-1 Java Custom Transform<br/>（P0 封版后或间隙增量，非阻塞）"]
    OPT2["OPT-2 增量水位与 CDC 替代批抽"]
    OPT3["OPT-3 HBase BulkLoad 与 RowKey 预分区优化"]
    OPT4["OPT-4 AST 语义血缘与只读 JOIN 白名单扩展"]
    T3 -.可选增强，不改变 P0 契约.-> OPT1
    T5 -.可选增强.-> OPT2
    T4 -.可选增强.-> OPT3
    T6 -.可选增强.-> OPT4
```

---

## 3. 逐日里程碑总表

| 日期 | 当日主任务 | 里程碑产出 | 当日硬放行门（未过不得宣称完成） |
| --- | --- | --- | --- |
| D1 `2026-12-28` | T0 | 目录骨架、严格 `.gitignore`、5 份设计文档、`README.md`、Git main 提交 | 目录/文档/条数/端口内存核对一致；`.gitignore` 命中核验通过；本地 commit，存在远端则 push `main`；工作区洁净 |
| D2 `2026-12-29` | T1 + T2 | `docker/docker-compose.yml`、各容器构建文件、7 容器启动；4 表 Schema JSON 契约、仿真生成器与单测 | 7 容器限额和 = 10.0 GiB、端口只绑 `127.0.0.1`；`fin-etl` 内 Java 17/Zeta/PySpark 3.5.3 自检通过；生成器同 seed 两次输出内容哈希 100% 相同 |
| D3 `2026-12-30` | T3 | 源端引导脚本、SeaTunnel 多源配置文件、ODS 快照与 manifest、`seatunnel` 运行日志 | SeaTunnel Zeta 实跑返回 0；ODS 四表+渠道源行数与源端/manifest 对得上；相同批次重跑不产生重复有效分区 |
| D4 `2026-12-31` | T4 | PySpark 清洗/DWD/DWS/ADS/HBase 作业脚本与表 DDL | 客户级关联无扇出（申请总额不变量通过）；12 指标可由公式复核；3 张白名单表 Schema 精确匹配；HBase RowKey 唯一且写入可查 |
| D5 `2027-01-01` | T5 | `governance/` 规则库、质量检查 CLI、PG 治理表 DDL、幂等 `run_pipeline.sh`、原子发布与对账 SQL | 正常批次 Exit 0；注入 P0 脏数据精确 Exit **2** 且生产表哈希不变；相同批次连跑 2 次结果哈希一致；`gov_etl_runs` 状态完整 |
| D6 `2027-01-02` | T6 | `api-service/` FastAPI 服务、限源 RAG、sqlglot AST 校验器、只读 DB 角色、pytest 测试 | 12 指标模板/映射全通；恶意 SQL 测试 100% 拦截；无 Key 与模拟超时在阈值内降级；返回必带 `data_origin`/`evidence_label`/`metric_refs` |
| D7 `2027-01-03` | T7（联调放行）+ T8 测试资产准备 | `web-dashboard/` Vue3 页面、Nginx 反代配置、端到端 UI 冒烟；T8 攻击与故障脚本 | `npm run build` 0 错误；页面展示实测/模拟标签、SQL、指标引用、降级徽标与 stale 横幅；Playwright 主流程 0 控制台错误；随后放行 T8 综合验收 |
| D8 `2027-01-04` | T8 收口 + T9 | 综合验收报告 `docs/acceptance_report.md`、最终 README（结果表回填）、合规检查与封版提交 | T8 所有硬验收证据落盘且通过；README 数字均可追溯到 `gov_etl_runs` 或验收报告；全量回归绿、commit/push main、工作区洁净 |

> **版本管理约定**：每个 T 阶段完成后先在本地运行该阶段测试与文档一致性脚本，再 `git add`（严禁 `git add -f` 强制添加被 `.gitignore` 拦截的文件）、`git commit`；配置远端 `origin` 时推送 `main`（若远端拒绝非快进，先拉取审计并人工解决，禁止 `push --force` 覆盖他人历史）。每次 push 后用 `git status --porcelain` 确认工作区为空。

---

## 4. T0–T9 交付物与硬验收标准

### T0｜骨架、协议与设计文档（2026-12-28）

- **前置依赖**：无。
- **交付物**：
  - 十个一级目录：`docker/`、`seatunnel/`、`spark-jobs/`、`governance/`、`api-service/`、`web-dashboard/`、`scripts/`、`tests/`、`docs/`、`logs/`（空目录以 `.gitkeep` 占位）。
  - 严格 `.gitignore`；5 份文档：`docs/hld.md`、`docs/task_dag.md`、`docs/bank_risk_metrics.md`、`docs/risk_anomaly_cases.md`、`docs/data_governance_rules.md`；根目录 `README.md`。
  - Git 初始分支 `main` 提交；若已配置远端则 push `main`。
- **硬验收标准**：
  1. 十个目录全部存在且被 Git 跟踪（通过 `.gitkeep`）；无原始 CSV、`.env`、密钥、`*.whl` 被跟踪。
  2. 文档内 7 容器 `mem_limit` 为 `0.7/2.0/0.8/1.5/3.5/1.0/0.5`，求和精确等于 `10.0`；宿主端口全部为 `127.0.0.1` 绑定且含指定端口集合。
  3. 指标编号 `[METRIC-001]`~`[METRIC-012]` 连续恰 12 个；故障案例 `[CASE-001]`~`[CASE-006]` 连续恰 6 个；治理规则 ≥20 条（本基线固定 **24 条**，六维各 4 条）且定义 Exit Code 2 分级；白名单 Schema 恰 3 张表。
  4. README 含背景-问题-数据-方法-结果占位-AI-运行-局限及 Apache SeaTunnel Apache-2.0 规范致谢；无伪造实测结果。
  5. `git status --porcelain` 为空；若 `git remote` 非空，`git ls-remote origin refs/heads/main` 与本地 `HEAD` 一致。

### T1｜7 容器基础设施与固化 ETL 镜像（2026-12-29）

- **前置依赖**：T0 通过。
- **交付物**：
  - `docker/docker-compose.yml`（仅 7 个服务，服务名/容器名严格 `fin-pg`、`fin-mssql`、`fin-mongo`、`fin-hbase`、`fin-etl`、`fin-api`、`fin-web`）。
  - `docker/` 下各子镜像 Dockerfile 与配置：`fin-etl`（OpenJDK 17 + SeaTunnel Zeta + PySpark 3.5.3 + 固定依赖清单）、`fin-hbase`（Standalone + 内置 ZK，配置 `HBASE_HEAPSIZE=768M` 与 `hbase.rest.port=8085`）、初始化 SQL/挂载脚本骨架。
  - 根目录模板文件 `env.example`（不触发 `.gitignore`），本地 `.env` 不入库。
  - `scripts/check_infra.ps1`（或跨平台 Python `scripts/check_infra.py`）：解析内存、端口、容器健康状态。
- **硬验收标准**：
  1. `docker compose config` 渲染后只有上述 7 个服务；`mem_limit` 解析求和 = `10.0 GiB`，逐一精确等于红线值。
  2. `docker port` 输出中所有映射均为 `127.0.0.1`，且宿主端口集合恰为 `{5433, 1434, 27018, 16010, 9090, 8085, 8001, 8081}`（`fin-etl` 无宿主端口映射）；PG 不用 5432、MSSQL 不用 1433、Mongo 不用 27017。
  3. Mongo 启动参数包含 `--wiredTigerCacheSizeGB 0.25`；HBase 环境变量 `HBASE_HEAPSIZE=768M` 且 ZK 由 HBase Standalone 内部托管（无独立 ZK 容器、无 2181 宿主映射）。
  4. 在 `fin-etl` 内一次执行：`java -version` 主版本为 `17`；SeaTunnel Zeta 版本可打印且可运行官方 smoke 作业；`python -c "import pyspark; assert pyspark.__version__ == '3.5.3'"` 退出码 0。镜像构建完成后断网运行自检不依赖 `pip install`/`apt install`。
  5. 7 容器连续运行 10 分钟全部 `healthy`（或无 healthcheck 时服务探活通过）且 `OOMKilled=false`，输出 `docker stats --no-stream` 快照留证。

### T2｜Home Credit Schema 契约与 `seed=42` 确定性生成器（2026-12-29）

- **前置依赖**：T0 通过（本地 Python 开发，与 T1 并行）。
- **交付物**：
  - `governance/schemas/home_credit_schema.json`（或等价 Python 常量文件，作为唯一 Schema 契约源）：定义 `application`、`bureau`、`previous_application`、`installments_payments` 的字段名、Kaggle 原始类型/映射类型、可空性、主键/关联键、枚举与单位。
  - `scripts/detect_data_source.py`：扫描用户配置的只读 CSV 路径，核验四个文件名/列头与 Kaggle Schema；生成 `source_manifest`（SHA-256、文件大小、行数、Schema 哈希）。
  - `scripts/generate_home_credit.py`：无 CSV 时按 `seed=42` 生成严格对齐 Schema 的四表数据（支持 `--scale` 行数缩放，默认固定）；日期相对天数、金额精度、缺失模式与 `NAME_CONTRACT_STATUS` 原始拼写（`Approved`/`Refused`/`Canceled`/`Unused offer`）符合契约。
  - 单测 `tests/test_generator.py`。
- **硬验收标准**：
  1. **Schema 对齐**：仿真输出列名集合、顺序或显式映射、数值/字符串类型与 Kaggle 四表契约逐项一致；不凭空删除 Kaggle 字段，衍生标记列只能以 `_flag`/`batch_id` 等独立后缀放在 DWD 而非伪装成原始列。
  2. **确定性**：固定 `seed=42` 连续生成 2 次到不同临时目录，排除文件元数据后每个表的行级内容 SHA-256 完全一致；改变 seed 则内容哈希改变。
  3. **主外键与逻辑**：`application.SK_ID_CURR` 唯一；`bureau.SK_ID_CURR`、`previous_application.SK_ID_CURR`、`installments_payments.SK_ID_CURR` 引用存在的申请客户（或按 manifest 声明的批次子集关系）；`installments_payments.SK_ID_PREV` 可关联 `previous_application`；`TARGET ∈ {0,1}`；`AMT_CREDIT > 0`。
  4. **诚实标签**：若输出仿真 CSV/Parquet，每批次 manifest 写 `data_origin=SYNTHETIC_HOME_CREDIT_SEED42`、`evidence_label=模拟`、`seed=42`；检测到真实 Kaggle CSV 时输出 `KAGGLE_HOME_CREDIT`、`evidence_label=实测` 与真实文件 SHA-256。生成器日志首行与末行打印数据源标签，绝不混淆。
  5. 默认生成规模（申请约 5 万行，或显式配置规模）在本机可在 5 分钟内完成且 `.gitignore` 成功拦截所有输出 CSV。

### T3｜多源源端引导与 SeaTunnel Zeta 采集入 ODS（2026-12-30）

- **前置依赖**：T1、T2 均通过。
- **交付物**：
  - `scripts/bootstrap_sources.*`：在 `fin-mssql` 内创建核心业务库/四张源表并幂等导入四表数据（全量快照按 `batch_id` 或快照表隔离），在 `fin-mongo` 写入渠道/事件文档集合并建立 `event_id` 唯一索引；真实源数据不允许无标签落库。
  - `seatunnel/config/`：Zeta 批作业配置（MSSQL JDBC Source → Parquet Sink；MongoDB Source → Parquet Sink；或四主表统一 JDBC + 渠道 Mongo Source），显式 `schema.fields` 与类型映射；连接参数从环境变量/挂载安全文件注入，不提交明文密码。
  - `seatunnel/jobs/` 运行入口包装与 ODS manifest 生成脚本。
- **硬验收标准**：
  1. 采集作业由 **SeaTunnel Zeta** 实际执行（日志含 SeaTunnel job ID 与 FINISHED/成功状态），不得用纯 Pandas `read_sql` 冒充 SeaTunnel 采集。
  2. MSSQL 四表 + Mongo 渠道事件（非降级模式）均落地到 `warehouse_hdfs/ods/` Parquet 快照；字段精度/Decimal 无截断丢值（抽样及总量比对）。
  3. 源端批次笔数 vs ODS 批次笔数未解释差异为 `0`；`application` 金额 `SUM(AMT_CREDIT)` 与源端 `SUM` 相对差异 ≤ `1e-6`（或分厘级容差）。
  4. 相同 `batch_id` 重跑：不产生 `_tmp` 残留误提交，ODS 可见快照集合不翻倍（分区原子替换或 manifest 去重指针）；中断作业只留下可回收临时目录。
  5. 运行日志含 `data_origin` 与 `evidence_label`（`实测` 或 `模拟`），无硬编码明文密码出现在日志或 Git diff。

### T4｜PySpark DWD 清洗、DWS/ADS 汇总与 HBase 画像写入（2026-12-31）

- **前置依赖**：T3 通过。
- **交付物**：
  - `spark-jobs/`：`job_dwd.py`、`job_ads.py`、`job_hbase_profile.py`（或职责等价模块）、共享 SparkSession/配置工具（`spark.driver.memory=1g` 等参数由环境覆盖但默认值受控）。
  - `docker/pg-init/`（或 `scripts/sql/`）白名单 3 表与 Staging 表 DDL，字段与 `bank_risk_metrics.md` 第 6 节 100% 对应。
  - HBase 表 `risk:client_profile_snapshot` 初始化脚本（建表、列族 `cf`、预分区或盐桶策略）。
- **硬验收标准**：
  1. **防扇出不变量**：DWD 客户级宽表一客户至多一行；DWD 的 `SUM(AMT_CREDIT)` 与去重后 `application` 的 `SUM(AMT_CREDIT)` 完全一致（差异 = 0），证明征信/历史申请/分期 1:N 先聚合再关联、未放大主表金额。
  2. **清洗可审计**：`DAYS_EMPLOYED=365243` 全部转为空值并保留 `employment_sentinel_flag=1` 计数；原始 ODS 不被改写；重复主键处理策略有审计计数。
  3. **指标精度**：在抽样的 3 个 `stat_date`（或批次观察日）上，独立 Python/SQL 重算 `[METRIC-001]`~`[METRIC-012]` 与 Spark 输出误差 ≤ `1e-6`（金额均值相对误差 ≤ `1e-6`）。
  4. **白名单表结构**：PG 中 `risk_mart.ads_portfolio_risk_d`、`risk_mart.dws_risk_segment_d`、`risk_mart.ads_recon_check_d` 恰 3 张；不包含 `SK_ID_CURR` 等明细键；`dws_risk_segment_d` 不存在 `apply_cnt < 50` 的已发布单元。
  5. **HBase 落库**：`risk:client_profile_snapshot` 行数与目标画像客户数一致，随机抽样 ≥20 个 RowKey 的 `cf` 字段与 DWD 对应客户值一致，且包含 `batch_id`、`data_origin`、`evidence_label`。

### T5｜六维治理门禁、监管对账、`gov_etl_runs` 与 Shell 幂等编排（2027-01-01）

- **前置依赖**：T4 通过。
- **交付物**：
  - `governance/rules.py`（或 YAML+Python 执行器）：实现 `docs/data_governance_rules.md` 全部 **24 条规则**（六维各 4 条，ID 一一对应）。
  - `scripts/check_quality.py`：CLI 契约——全过/仅 P1 告警 Exit `0`；执行器自身故障 Exit `1`；命中任一 P0 红线 Exit **`2`**，输出结构化 JSON（`failed_rule_ids`、`severity`、`observed_value`、`threshold`）并写 `gov_quality_results`。
  - `scripts/sql/governance_ddl.sql`：`gov_etl_runs`、`gov_quality_results`、对账辅助表与原子发布存储过程/事务 SQL。
  - `scripts/run_pipeline.sh`：统一幂等入口，具备参数校验、批次锁（PG advisory lock 或原子锁文件兜底，优先 PG `pg_advisory_lock` 防容器重启死锁）、阶段状态更新、SeaTunnel/Spark 串行调度、P0 阻断不发布。
- **硬验收标准**：
  1. **规则覆盖**：自动化测试逐项核对 24 个 `GOV-` ID 可执行、六维覆盖齐全；每条规则均返回 `rule_id`、`dimension`、`severity`、`passed`、`observed`、`threshold`。
  2. **Exit Code 2 阻断实证**：在正常批次完成后记录生产 3 表的内容哈希与 `as_of_ts`；注入一项确定的 P0 脏数据（如篡改 Staging `AMT_CREDIT` 或对账差异超阈值）运行流水线，进程退出码**精确为 `2`**，`gov_etl_runs` 对应阶段为 `QUALITY_BLOCKED` 且 `failed_rule_ids` 非空，生产 3 表哈希与 `as_of_ts` **完全不变**。
  3. **Exit Code 1 区分**：模拟源库端口不可达/临时网络断开，退出码为 `1` 而非 `2`，状态为 `FAILED`，同样不污染生产表。
  4. **幂等重跑**：同一 `batch_id` 与输入 manifest 连续运行 `run_pipeline.sh` 2 次，第二次命中幂等跳过或等价覆盖，`ads_portfolio_risk_d`/`dws_risk_segment_d`/`ads_recon_check_d` 行数与聚合哈希 100% 一致，`gov_etl_runs` 可追踪两次尝试且不产生脏重复分区。
  5. **监管对账报表**：可按 `stat_date` 查询各链路 `RECON-*` 规则的 `source_cnt`、`target_cnt`、`cnt_diff`、`source_amt`、`target_amt`、`amt_diff`、`recon_status` 与 `data_origin`/`evidence_label`。

### T6｜FastAPI、白名单 Text2SQL、限源 RAG 与熔断降级（2027-01-02）

- **前置依赖**：T5 通过（使用 T5 发布的脱敏白名单表联调，测试环境可预置脱敏 fixture）。
- **交付物**：
  - `api-service/` 可运行 FastAPI 应用与 `requirements.txt`（锁定 `sqlglot`、`fastapi`、`uvicorn`、`psycopg[binary]` 等版本；Pytest 测试列入开发依赖并固化镜像）。
  - REST 端点至少包括：
    - `GET /health`、`GET /ready`
    - `GET /api/v1/overview?stat_date=...`（组合概览与 12 指标）
    - `GET /api/v1/segments?stat_date=...&segment_type=...`（分群风险）
    - `GET /api/v1/reconciliation?stat_date=...`（对账明细与状态）
    - `GET /api/v1/runs?limit=...`（ETL 运行状态摘要）
    - `POST /api/v1/text2sql`（入参 `question`，可选 `execute` 默认 true；返回 `sql`、`rows`、`columns`、`metric_refs`、`rag_sources`、`guard_status`、`fallback_used`、`data_origin`、`evidence_label`、`as_of_ts`）
  - `sqlglot` AST 校验器、PG 只读角色 `risk_ro` 初始化 SQL、3 文档限源索引器（`chroma_db/` 或内存 TF-IDF 持久缓存）、无 Key/超时熔断器。
- **硬验收标准**：
  1. **白名单与字段隔离**：AST 拒绝任何不在 3 表白名单内的表（包括 `gov_etl_runs`、`information_schema.tables`、`pg_tables`、其他 Schema 限定表）；拒绝白名单 Schema 中不存在的列与 `SK_ID_CURR` 探测；只读 DB 角色直接在 `psql` 尝试 `SELECT` 非白名单表或执行 `UPDATE` 均报权限/只读错误。
  2. **SQL 注入与 AST 测试**：pytest 至少 **30 条** Text2SQL 安全用例，其中恶意/越权 SQL 不少于 **20 条**（含多语句 `; DROP TABLE`、注释绕过、`UNION SELECT` 系统表、`pg_sleep`、子查询跨表、`SELECT *`、CTEs 影子表、`INTO OUTFILE`、超限 `LIMIT`、DML/DDL），静态策略拦截率 **100%**，DB 审计确认 0 条恶意语句实际执行成功。
  3. **限源 RAG**：构造检索探针测试，断言所有返回给生成器的 chunk 其 `source_path` 都属于三份指定文档；指标公式命中的 `metric_refs` 均属于 `METRIC-001`~`METRIC-012`，不出现编造的伪编号（测试样本用 `UNKNOWN-METRIC-ID` 表示）；纯 CASE/GOV 命中不能生成无依据 SQL。
  4. **无 Key 降级**：不设置任何 LLM API Key 请求 12 个指标的典型中文问题（如“最近一期违约率是多少”“现金贷占比趋势”），返回 `200`、`fallback_used=true` 且 SQL 通过 AST 并查出结果；未知问题不执行 SQL，返回候选指标列表。
  5. **超时熔断**：测试用 mock 将 LLM 调用延迟设为 15s（配置超时 8s 或测试环境覆盖为 1s），客户端总响应不超过配置超时 + 2s 容差，且成功回退模板或给出明确降级响应，无未捕获异常。
  6. **指标数据标签**：所有业务查询响应（含 `/overview`、`/segments`、`/reconciliation`、`/text2sql`）均含非空 `data_origin` 与 `evidence_label ∈ {"实测","模拟"}`，值与底层行一致。

### T7｜Vue3 + Nginx 驾驶舱与全链路联调（2027-01-03）

- **前置依赖**：T6 通过（契约测试可用 mock 并行准备组件，联调验收必须连真实 `fin-api`）。
- **交付物**：
  - `web-dashboard/`：Vue 3 + Vite 工程（`package.json` 锁文件、`vite.config` 代理开发配置、构建产物 `dist/` 被 `.gitignore` 忽略）。
  - 至少 4 个核心视图（可单页分区块实现）：
    1. 组合风险总览：12 指标卡片、时间趋势/环比、数据源与 `实测`/`模拟` 徽标、`as_of_ts` 与 stale 告警横幅、质量降级提示。
    2. 分群风险分析：按受控 `segment_type`（年龄段、收入段、教育、地区等级等白名单枚举）筛选，展示样本量 `apply_cnt` 与违约率，空态/小样本抑制说明清晰。
    3. 监管对账中心：按链路/规则展示 `source_cnt` vs `target_cnt`、`cnt_diff`、`amt_diff`、`recon_status`，失败行高亮并可关联 `gov_etl_runs` 状态。
    4. 白名单 Text2SQL 控制台：自然语言输入、生成 SQL 展示、执行结果表格（分页/行数上限提示）、引用指标 `[METRIC-xxx]`、RAG 来源文档与编号、是否触发降级（`fallback_used`）标签、422/504 友好错误提示。
  - `docker/nginx.conf`（或 `web-dashboard/nginx.conf`）：监听 80，静态资源缓存策略，`/api/` 反向代理至 `http://fin-api:8000` 并透传必要 header 与超时配置（Text2SQL 代理超时建议 20s，大于后端熔断时间）。
  - 多阶段 Dockerfile；前端单元/组件测试与 Playwright 冒烟脚本。
- **硬验收标准**：
  1. 构建通过：干净依赖安装后 `npm run build`（或 pnpm 对应命令）退出码 0，TypeScript/Vue 类型检查无 error。
  2. 网络正确：浏览器访问 `http://127.0.0.1:8081`；DevTools/Playwright 网络日志确认页面 API 请求发往同源 `8081/api/...` 并经 Nginx 成功反代，不硬编码请求其他机器 IP。
  3. Playwright 覆盖四大视图加载与一次真实 Text2SQL 提问全流程：页面无白屏、无资源 404、浏览器 `console.error` 为 0；每个业务视图均可见 `实测` 或 `模拟` 标签及数据截止时间。
  4. 降级可见性：当后端返回 `fallback_used=true` 或 `stale=true` 时，页面明确显示降级/历史快照徽标，绝不伪装成实时精确结果。
  5. 容器运行内存保持在 `0.5 GiB` 限额内，`fin-web` 容器内无长期运行 Node 进程。

### T8｜端到端、非功能与红线综合验收（2027-01-03 晚准备收口，2027-01-04 上午放行）

- **前置依赖**：T7 正式通过，且 T8 测试资产已就绪。
- **交付物**：
  - `tests/` 下端到端集成、治理故障注入、Text2SQL 模糊测试（≥100 条对抗语句）与降级演练脚本。
  - `scripts/acceptance_all.py`（或 `.ps1` 包装）一键串起：静态 Compose 审查 → 容器健康/内存/端口审计 → 端到端流水线 2 次幂等 → P0 注入 Exit 2 → Text2SQL 攻击与无 Key/超时降级 → API/UI 冒烟。
  - `docs/acceptance_report.md`（入库）：记录运行时间、commit hash、镜像 digest、测试总数/通过数、耗时、内存峰值、`OOMKilled`、数据源标签（`实测` 或 `模拟`）及各项证据位置；原始日志留在本地 `logs/acceptance/`（不提交 Git）。
- **硬验收标准**：
  1. **从零复现**：清理本地生成卷/warehouse 测试目录后（脚本需明确确认路径只限本项目测试数据），按 README 命令可一次完成环境构建与全流程跑通。
  2. **资源硬线**：7 容器限额总和精确 10.0 GiB；全链路压跑 30 分钟无容器因 OOM 退出（`docker inspect` `State.OOMKilled=false`），常态 RSS 总和观测值记录在报告中；不改 `.wslconfig`。
  3. **端口硬线**：`docker port` 仅含 `127.0.0.1` 绑定与 T1 指定端口集合，扫描无任何 `0.0.0.0:`/`::: ` 对外发布。
  4. **质量硬线**：正常重跑幂等哈希一致；至少 3 类不同 P0 脏数据故障注入均返回精确 Exit Code `2` 且 Last-Good 生产数据不变。
  5. **AI 安全与可用硬线**：≥100 条对抗 SQL/提示词诱导用例中 **0 条越权读取或写操作被执行**；无 Key 与模拟 LLM 超时降级成功率（对支持范围内指标）= 100%。
  6. **HBase / Mongo 降级演练**：HBase 暂不可达时主白名单发布与 Text2SQL 仍可用并标记画像旁路降级；Mongo 不可达时未声明 `--core-only` 失败并保留 Last-Good，声明 `--core-only` 后按契约降级并显著标注。

### T9｜文档收口、合规审计与最终封版（2027-01-04）

- **前置依赖**：T8 硬验收全部通过。
- **交付物**：
  - 回填后的 `README.md` 第 5 节结果表（真实运行数值、证据出处、明确 `实测` 或 `模拟` 标签）与最新快速启动手册。
  - `docs/acceptance_report.md` 最终版；架构/指标/规则/案例编号交叉一致性检查报告。
  - 开源合规核对（Apache SeaTunnel Apache-2.0 致谢、修改声明模板、第三方许可证说明、数据使用声明）；`.gitignore` 复核与 Git 历史泄漏扫描（确认历史提交中也无 `.env`/密钥/CSV）。
- **硬验收标准**：
  1. README 结果表无“占位”残留，每个数字都能指向 `gov_etl_runs` 查询结果、`docs/acceptance_report.md` 小节或测试输出；若数据为仿真生成，`data_origin` 与 `模拟` 标签明确，绝不写成 Kaggle 实测。
  2. 指标 12 个、案例 6 个、规则 24 条、白名单表 3 张在代码、文档与测试中集合完全一致（自动化脚本检查缺失/多余编号即失败）。
  3. `git grep`（含 `--cached` 或历史检查）无 `.env`、私钥、明文密码提交记录，无 `*.csv` 原始数据被跟踪；`.gitignore` 必拦项全部通过 `git check-ignore`。
  4. 最终全量测试通过并提交到 `main`；有远端则 push 到 `origin/main` 并核对远端 commit hash 与本地一致；`git status --porcelain` 输出为空。

---

## 5. 可选增强（OPT，不属于 P0 放行阻塞项）

> **实施纪律**：OPT 只允许在对应 P0 主线绿灯后、利用剩余时间增量开发；任何 OPT 失败可独立关闭开关回退，**严禁修改 7 容器清单、10.0 GiB 内存上限、端口绑定规则、3 张白名单表安全边界或 T0–T9 已通过的验收断言**。OPT 依赖一律在镜像构建阶段安装，严禁容器运行后手工装包。

### OPT-1｜SeaTunnel Java Custom Transform 插件（优先级最高）

- **目标**：用 SeaTunnel 官方自定义 Transform SPI 实现一条贴近金融业务、在采集流内完成的确定性转换（例如：敏感字段脱敏/Hash 掩码 + 金额异常标记 + 渠道事件标准化），展示 Java 17 与 SeaTunnel 插件扩展能力。
- **技术契约**：
  - 基于 Java 17 与锁定版本的 SeaTunnel Plugin API/Transform API 编写 Maven 多模块（或独立模块）插件，声明插件发现文件（如 `META-INF/services/...` 及对应 `plugin-mapping.properties` / 插件描述约定，按锁定 SeaTunnel 版本官方规范执行）。
  - 在 `fin-etl` Dockerfile **多阶段构建阶段**执行 `mvn -B package`，将产物 JAR 复制到 SeaTunnel `plugins/` 或对应 connector 依赖目录（依官方插件加载规范），非 root 运行权限收敛，校验 JAR SHA-256。
  - 输入输出 Schema 显式声明；插件为纯函数/无外部状态，失败抛带行上下文摘要（脱敏）的异常而不静默丢行。
  - 配置开关 `enable_custom_transform=false`（默认 P0 基线关闭，避免影响主链路）；开启时使用单独测试批次运行，不改生产 3 表指标口径。
- **硬验收标准（启用 OPT-1 验收时必须全过）**：
  1. `mvn -B test` 单元测试 100% 通过（覆盖正常映射、空值、极端值、非法枚举抛错/标记）。
  2. 镜像构建日志证明 JAR 在构建期装入；容器运行后 `seatunnel` 配置引用该 Transform 跑通 smoke 数据 ≥1,000 行，输入/输出行数守恒、字段类型与预期一致。
  3. 关闭开关后 P0 原有 SeaTunnel 作业与回归测试不受影响；`fin-etl` 仍 ≤ `3.5 GiB` 限额且无 OOM。

### OPT-2｜增量水位抽取与幂等合并

- **目标**：以 `DAYS_ID_PUBLISH` 或源表 `update_ts`/`ingest_batch_id` 高水位实现增量抽取替代每次全量。
- **边界与验收**：水位只在事务提交成功后推进；迟到数据允许回看窗口（如 5 分钟/1 批重叠）并在 DWD 按键幂等去重；测试注入乱序到达数据后结果与全量重算一致。`gov_etl_runs.source_watermark` 记录推进前后值。不引入 Kafka/CDC 新容器（如需 CDC 仅做设计论证，不落地新组件）。

### OPT-3｜HBase BulkLoad 与 RowKey 预分区优化

- **目标**：用 Spark 生成 HFile 经 `completebulkload` 或 Salt Bucket 预分区写入优化画像宽表导入。
- **边界与验收**：RowKey 散列桶 `0..15` 固定可复现；对比 BulkLoad 与普通 Put 的吞吐和写入耗时并写入报告；HBase 不可用时仍遵循主链路降级矩阵，不阻塞 PG ADS 发布。

### OPT-4｜Text2SQL 受控 JOIN 血缘与 AST 语义校验增强

- **目标**：在严格规则下开放少量预批准的只读 JOIN（例如 `ads_recon_check_d` 与运行汇总视图的显式白名单视图关联，仍为脱敏聚合粒度），并展示字段级血缘解释。
- **边界与验收**：任何新增开放对象必须先扩充“白名单表/视图 Schema 与角色权限”的设计变更记录，不能通过解析器漏洞放行；默认 P0 仍为 3 表单表查询，OPT-4 关闭时原有测试全绿。AST 对未批准 JOIN、非等值自连接、导致行数爆炸的关联仍一律拦截。

---

## 6. 阶段门禁与回滚规则

1. **门禁前置**：每个 T 任务的“完成”定义 = 交付物落盘 + 对应硬验收命令实际执行通过 + 文档/日志标签合规 + 本地 commit（有远端则 push `main`）。
2. **禁止带病推进**：上游门禁未过时可并行做不依赖其结果的文档/测试桩准备，但下游正式数据发布与验收不得宣称完成。
3. **回滚优先用 Git revert / 固定镜像摘要**：封版后若回归失败，用 `git revert` 回滚问题提交（不改写已 push 的公共历史），并记录原因。
4. **数据回滚靠 Last-Good**：Staging 永不直接替换生产未过门禁的数据；PG 保留上一成功 `stat_date`/批次发布快照与运行账本，支持按 `batch_id` 追溯和事务内恢复。
