# 数据治理质量红线与六维规则集（RAG 受控语料）

- 文档编号：`DATA-GOV-v1.0`
- 版本：`v0.1.0-T0`
- 规则规模：**24 条正式规则**，覆盖 **6 个数据治理维度，每个维度恰好 4 条**（满足“≥20 条六维规则”硬约束）。
- 六个维度：完整性（Completeness）、唯一性（Uniqueness）、一致性（Consistency）、准确性（Accuracy）、及时性（Timeliness）、合规性（Compliance/Security）。
- RAG 定位：本文件用于回答“某质量规则检查什么、为什么阻断、命中后如何处置、Exit Code 2 代表什么”。规则文档不授权 Text2SQL 查询规则中引用的内部表；白名单查询表仍严格限于 3 张 ADS/DWS 汇总表。
- 数据标签声明：下文阈值均为治理契约参数；示例失败计数为**模拟示例**，非当前实测结果。

---

## 1. 严重度、Exit Code 与发布阻断分级

### 1.1 Shell / 质量门禁进程退出码契约（离线流水线与 CI）

本项目严格区分 **Exit Code 1（运行/基础设施故障）** 与 **Exit Code 2（治理/安全红线阻断）**，调用方不得把所有非零退出码混为一谈：

| 进程退出码 | 分类 | 触发条件 | 对生产数据的影响 | 是否自动重试 |
| --- | --- | --- | --- | --- |
| **`0`** | 通过（含非阻断预警通过） | 所有 P0 规则通过；允许存在 P1 预警（P1 命中时 `quality_status='WARN'`、批次状态 `DEGRADED`） | 允许按原子事务发布（若仅 P1 预警则附带质量提示标签） | 不需要；同批次幂等跳过或事务替换 |
| **`1`** | 执行/系统/基础设施异常 | SeaTunnel 进程非零退出、PySpark 崩溃/异常、数据库连接失败、网络超时、磁盘写满、未取得编排锁、SQL 事务回滚等程序未能完成检查的情况 | **不发布新数据**，保留 Last-Good；`gov_etl_runs.status='FAILED'` 并记录 `exit_code=1` | 可按上限策略重试基础设施错误（如最多 2 次指数退避），不可无限重试 |
| **`2`** | **治理红线 / 安全基线阻断（P0 Block）** | 质量门禁脚本完整执行了检查，发现 **≥1 条 P0 级规则不通过**；或发布前 CI 安全基线（规则/指标编号契约、AST 攻击样本穿透）验证失败 | **强制阻断 Staging → Production 发布**，旧生产表与 Last-Good 哈希完全不变；`gov_etl_runs.status='QUALITY_BLOCKED'`、`exit_code=2`、`failed_rule_ids` 记录全部已发现 P0 规则 ID | **禁止盲目自动重试发布**（必须先修数据、映射或规则问题并产生新 `run_id` 再跑） |

> **防止 Exit Code 误用补充约定**：
> - Python 标准库 `argparse` 在命令行参数拼写错误时默认也返回 `2`。为避免与治理阻断混淆，`scripts/check_quality.py` 必须自定义参数解析错误处理或包装器：参数格式错误改写为返回 **Exit Code 1** 并打印 `INVALID_ARGUMENT`（或进入 Shell 包装层先做参数校验并以 Exit `1` 退出），确保 **任何返回 Exit Code `2` 的情况都可在日志和 `gov_etl_runs` 中找到明确的 `QUALITY_BLOCKED` 治理记录**。
> - Text2SQL 在线 HTTP API 的单次请求拒绝使用 HTTP `422`/`403`、超时使用 HTTP `504`，不是进程退出码。但 T6/T8/T9 的离线 CI/验收脚本在发现“恶意 SQL 穿透 AST/白名单”时返回 **Exit Code 2**，阻止系统封版。

### 1.2 规则严重度分级

| 严重度 | 定义 | 阈值命中后 `quality_status` | 退出码 | 业务动作 |
| --- | --- | --- | --- | --- |
| **P0（红线/硬阻断）** | 会造成账实不符、主键重复/扇出、标签失真、隐私泄露、伪造实测标签或安全护栏穿透的问题 | `BLOCKED` | **精确 `2`** | 阻断发布；写入失败规则证据；前端仅展示 Last-Good 并标 stale（若超新鲜度阈值） |
| **P1（软红线/预警降级）** | 不直接造成核心账实错误，但影响时效、运行效率或需人工关注的现象 | `WARN`（若同时 P0 失败则整体仍为 `BLOCKED`） | `0`（当且无 P0 失败时） | 可发布但标记质量预警；驾驶舱提示，生成待办供复盘 |

**判定汇总逻辑**（`scripts/check_quality.py` 必须按此顺序执行）：

```text
1. 加载本批次 Staging 表与 ODS 快照 manifest、gov_etl_runs 上下文；
2. 按依赖顺序执行全部 24 条规则（同维度可并行只读查询，但单查询设 statement_timeout）；
3. 每条规则产生 {rule_id, dimension, severity, passed, observed_value, threshold, sample_evidence_hash}；
4. 全量写入 PG gov_quality_results（该写入使用独立审计事务，不依赖 Staging 发布事务）；
5. 若写审计结果本身失败 → 视为治理不可证明，返回 Exit Code 1（或保守阻断为 1，绝不能未审计发布）；
6. 若存在任一 passed=False 且 severity='P0' → 输出全部失败 rule_ids，退出码 = 2，外层 Shell 绝不调用 publish 事务；
7. 否则若存在 passed=False 且 severity='P1' → 退出码 = 0，批次标记 DEGRADED/WARN；
8. 否则 → 退出码 = 0，批次标记 PASS，进入原子发布。
```

---

## 2. 六维规则总览与条数核对表

| 维度 | 编码前缀 | 规则编号清单 | 条数 | 其中 P0（Exit 2） | 其中 P1（Exit 0 预警） |
| --- | --- | --- | ---: | ---: | ---: |
| 完整性 Completeness | `GOV-COM-` | `GOV-COM-001`、`GOV-COM-002`、`GOV-COM-003`、`GOV-COM-004` | **4** | 4 | 0 |
| 唯一性 Uniqueness | `GOV-UNQ-` | `GOV-UNQ-001`、`GOV-UNQ-002`、`GOV-UNQ-003`、`GOV-UNQ-004` | **4** | 4 | 0 |
| 一致性 Consistency | `GOV-CON-` | `GOV-CON-001`、`GOV-CON-002`、`GOV-CON-003`、`GOV-CON-004` | **4** | 4 | 0 |
| 准确性 Accuracy | `GOV-ACC-` | `GOV-ACC-001`、`GOV-ACC-002`、`GOV-ACC-003`、`GOV-ACC-004` | **4** | 4 | 0 |
| 及时性 Timeliness | `GOV-TIM-` | `GOV-TIM-001`、`GOV-TIM-002`、`GOV-TIM-003`、`GOV-TIM-004` | **4** | 3 | 1 |
| 合规性 Compliance | `GOV-SEC-` | `GOV-SEC-001`、`GOV-SEC-002`、`GOV-SEC-003`、`GOV-SEC-004` | **4** | 4 | 0 |
| **合计** | **6 个维度** | **24 个唯一规则 ID** | **24** | **23** | **1** |

> 规则 ID 使用规则：正文每节标题给出一次带方括号的标准引用编号（如 `[GOV-COM-001]`），正文交叉引用可用不带方括号的代码形式（如 `GOV-COM-001`），便于脚本精确提取 24 个定义节点。

---

## 3. 维度一：完整性规则（Completeness，`GOV-COM-001` ~ `004`）

### [GOV-COM-001] 核心四表批次行数非零且与源端快照一致

- **检查对象/范围**：`application`、`bureau`、`previous_application`、`installments_payments` 的源端批次快照、SeaTunnel 落地 ODS Parquet 及 Staging 主表（`MSSQL_TO_RAW` 链路）。
- **检查逻辑/参考 SQL**：
  - 从 `source_manifest`（不可变 JSON/Parquet manifest，含 `batch_id`、表名、抽取过滤条件、期望行数）读取期望笔数 `expected_rows`；与 ODS `_SUCCESS` 分区内物理行数 `ods_rows` 比对。
  - 约束：`ods_rows = expected_rows` 且对 `application` 必须 `ods_rows > 0`；其余三表若在源端 manifest 中声明为空（例如特定空测试批次）允许相等，但默认主批次四表均须非空（`ods_rows > 0`）。
- **阈值**：`ABS(ods_rows - expected_rows) = 0`；核心主表 `application` 行数 `> 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：不生成后续 DWD/ADS 发布；`gov_etl_runs.failed_rule_ids` 写入本规则 ID；核对 SeaTunnel 分片是否漏读或文件 Sink 是否只完成部分提交。
- **关联案例 / 指标**：关联 `CASE-004`、`CASE-005`；保护 `METRIC-001` 样本基数。

### [GOV-COM-002] 业务主键与外键关联键零空值

- **检查对象/范围**：ODS/DWD 四表的关键标识列。
- **检查逻辑/参考 SQL**：
  - `application`：`SK_ID_CURR`；
  - `bureau`：`SK_ID_BUREAU`、`SK_ID_CURR`；
  - `previous_application`：`SK_ID_PREV`、`SK_ID_CURR`；
  - `installments_payments`：`SK_ID_PREV`、`SK_ID_CURR`、`NUM_INSTALMENT_NUMBER`。
  - 统计上述任一列 `IS NULL` 的行数之和（`null_key_rows`）。
- **阈值**：`null_key_rows = 0`（关键键非空率 = `100%`）。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：阻断发布；将含空键的源主键范围/行偏移写入隔离审计文件（隔离文件也只在本地数据目录，不入 Git），通知上游源表约束检查。
- **关联案例 / 指标**：关联 `CASE-005`；所有依赖客户去重的指标（如 `METRIC-001`）。

### [GOV-COM-003] 风险标签与核心金额/状态字段缺失率不超基线

- **检查对象/范围**：有标签 `application` 快照（`TARGET`、`AMT_CREDIT`、`AMT_INCOME_TOTAL`、`AMT_ANNUITY`）与 `previous_application.NAME_CONTRACT_STATUS`。
- **检查逻辑/参考 SQL**：
  - 硬缺失：`TARGET IS NULL` 或 `AMT_CREDIT IS NULL`（在已声明为有标签训练样本的 `A` 集合内）。
  - 容忍上限：`AMT_INCOME_TOTAL` 缺失率 `<= 0.1%`（Home Credit 通常近 0 缺失）；`AMT_ANNUITY` 缺失率 `<= 2.0%`（原始数据存在约 1% 量级缺失，基线留合理余量但超 2% 说明抽取/映射异常）；`previous_application.NAME_CONTRACT_STATUS` 缺失率 `<= 0.1%`。
  - 缺失率公式：`COUNT(col IS NULL) / COUNT(*)`。
- **阈值**：`TARGET` 缺失数 = `0` 且 `AMT_CREDIT` 缺失数 = `0`；`AMT_INCOME_TOTAL` 缺失率 `≤ 0.001`；`AMT_ANNUITY` 缺失率 `≤ 0.02`；`NAME_CONTRACT_STATUS` 缺失率 `≤ 0.001`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：禁止发布受影响快照；检查 JDBC 字段名映射、列位置错位或分隔符错位；不允许用简单填 `0` 把缺失收入/年金伪装成无负担。
- **关联案例 / 指标**：关联 `CASE-003`；保护 `METRIC-002`、`METRIC-003`、`METRIC-004`、`METRIC-006`、`METRIC-011`。

### [GOV-COM-004] ODS 快照完整性标记与 Schema 契约列齐全

- **检查对象/范围**：四个 ODS 表目录的 `_SUCCESS` 标记、批次 manifest、Parquet 物理 Schema 与 `home_credit_schema.json` 契约。
- **检查逻辑/参考 SQL（文件/Schema 元数据校验）**：
  - 每表必须有 `_SUCCESS` 文件且对应 SeaTunnel 作业在账本中为 `SUCCEEDED`；
  - 契约声明的原始字段集合必须是实际 Parquet 列集合的子集（额外审计列须以批准前缀如 `batch_id`/`data_origin`/`evidence_label`/`source_row_hash` 存在），缺列数 `missing_col_cnt = 0`；
  - 元数据三列 `batch_id`、`data_origin`、`evidence_label` 缺失或空字符串行数必须为 `0`；四张 ODS 批次覆盖齐全（除非批次计划书显式声明某外部源按契约降级，且降级标记落库）。
- **阈值**：缺列数 `= 0`；未提交 `_SUCCESS` 批次数 `= 0`；元数据标签缺失行数 `= 0`；非批准缺失表数 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：重跑缺失表的 SeaTunnel 原子抽取到临时目录；不得让 Spark 读取半成品目录。
- **关联案例 / 指标**：关联 `CASE-004`、`CASE-005`；保护所有下游指标输入完整性。

---

## 4. 维度二：唯一性规则（Uniqueness，`GOV-UNQ-001` ~ `004`）

### [GOV-UNQ-001] `application` 申请客户主键零重复

- **检查对象/范围**：DWD `application` 客户主表与 Staging 待发布客户主集（键 `SK_ID_CURR`）。
- **检查逻辑/参考 SQL**：
  `SELECT COUNT(*) AS dup_keys FROM (SELECT SK_ID_CURR FROM dwd_application GROUP BY SK_ID_CURR HAVING COUNT(*) > 1) t;`
- **阈值**：`dup_keys = 0`（主键唯一率 `100%`）。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：若来自 SeaTunnel 源抽取重复，重跑临时目录；若来自源端本身重复且非已知清洗规则覆盖，禁止任意保留第一条，必须进入隔离审计并核对业务版本字段。
- **关联案例 / 指标**：关联 `CASE-001`；保护 `METRIC-001`~`METRIC-006`。

### [GOV-UNQ-002] 征信账户与历史申请主键零重复

- **检查对象/范围**：`bureau.SK_ID_BUREAU` 与 `previous_application.SK_ID_PREV`。
- **检查逻辑/参考 SQL**：分别对 `bureau` 按 `SK_ID_BUREAU` 分组、对 `previous_application` 按 `SK_ID_PREV` 分组执行 `HAVING COUNT(*) > 1` 计数，求和为 `dup_biz_keys`。
- **阈值**：`dup_biz_keys = 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：阻断 DWD 客户预聚合发布；核查 SeaTunnel JDBC 并行分片（partition column 范围重叠会导致重复抽取）或分页 join 键选择错误。
- **关联案例 / 指标**：关联 `CASE-001`、`CASE-004`；保护 `METRIC-007`、`METRIC-008`、`METRIC-011`。

### [GOV-UNQ-003] 分期明细粒度去重受控且无冲突放大

- **检查对象/范围**：`installments_payments` ODS 与 DWD 期次粒度键 `(SK_ID_PREV, NUM_INSTALMENT_NUMBER, NUM_INSTALMENT_VERSION)`。
- **检查逻辑/参考 SQL**：
  - DWD 输出必须满足上述三元组 `HAVING COUNT(*) > 1` 的组数为 `0`；
  - ODS 原始三元组重复行中，若金额（`AMT_INSTALMENT`、`AMT_PAYMENT`）或 `DAYS_ENTRY_PAYMENT` 不一致则定义为“冲突重复”。冲突重复行占比 `conflict_dup_rate = conflict_dup_groups / total_groups`；T2 仿真器生成时冲突重复率恒为 0。对 Kaggle 原始 CSV 若存在版本差异，须通过 `NUM_INSTALMENT_VERSION` 或明确版本排序规则保留最新版本并记录去重审计表，严禁静默随机删行。
- **阈值**：DWD 三元组重复组数 `= 0`；ODS 未解释的冲突重复组占比 `= 0`（已登记进版本清洗审计表且规则可复现的除外，审计表行数须与消除数一致）。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：阻断发布，回查分期抽取分片键是否重叠或去重窗口函数排序键不确定（禁止不带确定性 tie-breaker 的 `row_number()` 后固定取第一条）。
- **关联案例 / 指标**：关联 `CASE-001`、`CASE-002`；保护 `METRIC-009`、`METRIC-010` 分母 `due_instalment_cnt`。

### [GOV-UNQ-004] 三张白名单生产表主键与发布批次唯一

- **检查对象/范围**：`risk_mart.ads_portfolio_risk_d`、`risk_mart.dws_risk_segment_d`、`risk_mart.ads_recon_check_d` 的 Staging 批次集合与原子替换目标分区。
- **检查逻辑/参考 SQL**：
  - 总览：`GROUP BY stat_date HAVING COUNT(*) > 1` 组数 = 0，且同一 `stat_date` 的 Staging 批次对当前快照应为完整替换而非追加；
  - 分群：按 `(stat_date, segment_type, segment_value)` 分组重复组数 = 0；
  - 对账：按 `(stat_date, source_system, recon_rule_code)` 分组重复组数 = 0；
  - 发布事务外并发检查：不存在另一个 `status='RUNNING'` 且指向同一目标 `stat_date` 的 `publish_pg` 记录（配合 PG advisory lock 双保险）。
- **阈值**：三类重复组数全部 `= 0`；并发发布者数量 `<= 1`（仅当前 run）。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：终止本次发布事务，保留旧生产快照；排查重跑脚本是否绕过 Staging 直接 `INSERT` 或漏带 `stat_date` 删除条件。
- **关联案例 / 指标**：关联 `CASE-004`；保护全部 12 项指标不被重跑翻倍。

---

## 5. 维度三：一致性规则（Consistency，`GOV-CON-001` ~ `004`）

### [GOV-CON-001] 跨表外键孤儿记录零未声明残留

- **检查对象/范围**：`bureau`、`previous_application`、`installments_payments` 中的 `SK_ID_CURR`，以及 `installments_payments.SK_ID_PREV` 与 `previous_application.SK_ID_PREV` 的引用关系。
- **检查逻辑/参考 SQL**：
  - 以完整快照父集（全量抽取的 `application_all` 或包含全部声明父键的清单）为参照执行 LEFT ANTI JOIN：
    - 未匹配父集且 **不在** manifest 声明的“本次只处理子队列所排除客户哈希集合”中的孤儿行数为 `unexplained_orphans`；
    - `installments_payments.SK_ID_PREV` 在完整 `previous_application` 中找不到对应记录的孤儿数同样计入（若原始 Kaggle 批次抽取策略声明了只抽取部分 previous 合同，则必须在 manifest 中声明排除清单，孤儿键哈希须 ⊆ 声明排除集）。
- **阈值**：未在源 manifest 中声明解释的孤儿关联记录数 `unexplained_orphans = 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：核对多源抽取是否用了同一批次过滤条件或错误关联键；禁止用 INNER JOIN 悄悄丢掉孤儿账单并把对账分母改小。
- **关联案例 / 指标**：关联 `CASE-005`；保护 `METRIC-007`~`METRIC-011` 口径覆盖一致性。

### [GOV-CON-002] 跨源抽取笔数与链路环节笔数恒等

- **检查对象/范围**：链路 `MSSQL_TO_RAW`（MSSQL 四表批次快照 vs ODS 四表）、`DWD_TO_ADS`（DWD 去重申请客户数 vs ADS 总览 `apply_cnt`）。
- **检查逻辑/参考 SQL**：
  - 对每个核心表计算 `ABS(source_cnt - target_cnt)`；正常去重规则已在 manifest 登记时，使用 `source_cnt - registered_dedup_removed_cnt` 作为期望目标笔数 `expected_target_cnt`，差异 `unexplained_diff = ABS(expected_target_cnt - target_cnt)`。
  - 总览层面核对 `ads_portfolio_risk_d.apply_cnt` 等于该观察日 `A` 集合去重客户数（任何 `sum(apply_cnt)` 与总览对账仅作为参考，因为单维分群桶合并 Other/抑制后总和不等于全集；此规则明确**禁止**错误要求 `SUM(dws.apply_cnt) == ads.apply_cnt`，因为分群做了 `<50` 单元抑制/合并）。正确恒等式是：若所有桶均未被抑制且全覆盖，`SUM` 应相等；启用抑制时，被抑制桶客户数之和必须与抑制审计表 `suppressed_apply_cnt` 精确相等：`SUM(已发布桶 apply_cnt) + suppressed_apply_cnt = ads.apply_cnt`（对于同一互斥且穷尽的 `segment_type` 维度，例如 `AGE_BAND`）。
- **阈值**：四表 `MSSQL_TO_RAW` 未解释笔数差 `= 0`；`DWD_TO_ADS` 客户主表未解释笔数差 `= 0`；分群 `SUM(published apply_cnt) + suppressed_apply_cnt = ads.apply_cnt` 对覆盖型维度成立。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：写入 `ads_recon_check_d`（或内部对账审计明细）`recon_status='FAIL'` 并阻断发布；定位差异发生在抽取、清洗还是汇总环节。
- **关联案例 / 指标**：关联 `CASE-004`、`CASE-005`；保护 `METRIC-001`、`METRIC-012`。

### [GOV-CON-003] 跨源授信金额精度与总额一致

- **检查对象/范围**：`application.AMT_CREDIT` 在 MSSQL 源快照 → ODS → DWD 去重主表 → ADS 校验聚合中的金额合计。
- **检查逻辑/参考 SQL**：
  - 各层统一使用 `Decimal(38,2)` / `NUMERIC(38,2)` 求和，禁止中间转浮点 `DOUBLE`；
  - 计算 `amt_diff_abs = ABS(source_amt_sum - target_amt_sum)` 与相对差 `amt_diff_rel = amt_diff_abs / NULLIF(ABS(source_amt_sum), 0)`。
- **阈值**：`amt_diff_abs <= GREATEST(0.01, 0.000001 * ABS(source_amt_sum))`，且若 `source_amt_sum = 0` 则 `amt_diff_abs <= 0.01`；`cnt_diff = source_cnt - target_cnt` 恒等式同步校验。对于 `application.AMT_CREDIT` 主表无去重剔除时，期望 `amt_diff_abs <= 0.01`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：阻断发布；排查单位换算（元/分放大 100 倍）、Decimal 精度截断、币种混加或 `SUM` 被扇出放大。
- **关联案例 / 指标**：关联 `CASE-001`、`CASE-005`；保护 `METRIC-004` 与对账 `RECON-AMT-CREDIT`。

### [GOV-CON-004] 指标内部恒等式、分母审计列与对账差值自洽

- **检查对象/范围**：Staging 版 3 张白名单表的所有比率列、计数列与差额列。
- **检查逻辑/参考 SQL**：
  - 组合与分群表共同恒等式：
    - `ABS(default_rate - default_cnt::numeric / NULLIF(apply_cnt,0)) <= 1e-6`；
    - `default_cnt <= apply_cnt` 且 `bureau_covered_cnt <= apply_cnt`；
    - `instalment_dpd30_rate <= instalment_dpd_pos_rate + 1e-8`；
    - 非空列无 `NULL`（允许为 NULL 的 `annuity_income_ratio`、`bureau_overdue_client_rate` 仅在对应有效分母审计值满足条件时非空）。
  - 对账表恒等式：`cnt_diff = source_cnt - target_cnt`、`amt_diff = source_amt - target_amt`（`NUMERIC` 精确比较）；`recon_status` 与规则阈值一致（`RECON-ROW-CNT` 且 `cnt_diff<>0` 时不能标 `PASS`）。
  - `ads_portfolio_risk_d.recon_diff_rate` 与按 `ads_recon_check_d` 中同一 `stat_date`、`recon_rule_code='RECON-ROW-CNT'` 的 `SUM(ABS(cnt_diff))/NULLIF(SUM(source_cnt),0)` 差异 `<= 1e-8`。
- **阈值**：违反上述任一等式/不等式的行数 `= 0`（容差内视为通过）。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：阻断发布；核对 Spark 聚合与 Python/SQL 汇总公式版本，禁止分子分母来自不同过滤样本。
- **关联案例 / 指标**：关联 `CASE-002`、`CASE-005`；保护 `METRIC-003`、`METRIC-009`、`METRIC-010`、`METRIC-012`。

---

## 6. 维度四：准确性规则（Accuracy，`GOV-ACC-001` ~ `004`）

### [GOV-ACC-001] `TARGET` 取值域合法且标签总量与源端一致

- **检查对象/范围**：有标签申请集 `A` 的 `TARGET` 字段（DWD 与源端 MSSQL/CSV 对照）。
- **检查逻辑/参考 SQL**：
  - `SELECT COUNT(*) FROM A WHERE TARGET NOT IN (0,1) OR TARGET IS NULL;` → 必须为 0；
  - `ABS(SUM(source A.TARGET) - SUM(dwd A.TARGET)) = 0`，且当源端 `SUM(source A.TARGET) > 0` 时 DWD `SUM(TARGET)` 必须 `> 0`（防止意外 `WHERE TARGET = 0` 清洗污染）；
  - `application_test` 等无标签输入不得进入白名单标签快照（通过 manifest 文件名/表来源类型检查）。
- **阈值**：域外/NULL 行数 `= 0`；源 DWD `TARGET` 总和差 `= 0`；非标签源混入批次 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：阻断发布，触发标签污染排查流程；不得以固定违约率先验值填充替换。
- **关联案例 / 指标**：关联 `CASE-003`；保护 `METRIC-002`、`METRIC-003`。

### [GOV-ACC-002] 金额字段非负/正值物理域与数值精度合法

- **检查对象/范围**：`AMT_CREDIT`、`AMT_ANNUITY`（非空时）、`AMT_INCOME_TOTAL`（非空时）、`AMT_INSTALMENT`、`AMT_PAYMENT`（非空时）。
- **检查逻辑/参考 SQL**：
  - 硬域约束：`AMT_CREDIT <= 0` 的行数为 `0`；`AMT_ANNUITY < 0`、`AMT_INCOME_TOTAL < 0`、`AMT_INSTALMENT < 0` 的行数均为 `0`（`AMT_PAYMENT` 若源端出现极少量冲正/退款负值，不硬杀原始层，但进入统计异常计数并在 manifest 声明；P0 硬杀条件为超出 Decimal(38,2) 可表示范围或 NaN/Infinity）。
  - 精度约束：字段值 `ABS(val) >= 10^36` 或含超过 2 位小数且未经声明舍入规则的源字段数 `= 0`（按 Kaggle 契约源金额为两位小数尺度）。
- **阈值**：上述硬域违规行数 `= 0`；超精度/非有限数值行数 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：隔离违规批次并阻断发布；金额极小单位错误（如分当元导致 100 倍）结合 `GOV-CON-003` 总额比判断。
- **关联案例 / 指标**：关联 `CASE-001`、`CASE-005`；保护 `METRIC-004`、`METRIC-006`。

### [GOV-ACC-003] 年龄/雇佣天数物理域合法且 Kaggle 哨兵值正确处理

- **检查对象/范围**：`DAYS_BIRTH`、原始 `DAYS_EMPLOYED` 与 DWD 清洗后的雇佣天数及哨兵标记列（如 `employment_sentinel_flag`）。
- **背景知识（Kaggle 已知特性）**：Home Credit 的 `DAYS_EMPLOYED` 中存在著名特殊哨兵值 `365243`（正数，约对应 1000 年工作时长），业务上表示无正式雇佣/特定非在职状态标记，绝不能当作真实工作年限；`DAYS_BIRTH` 为负整数（申请日往前推）。
- **检查逻辑/参考 SQL**：
  - 原始年龄天数硬域：`DAYS_BIRTH BETWEEN -36525 AND -6570`（约 18 至 100 岁）；超出范围的原始行数 `age_invalid_rows` 必须为 0。
  - 哨兵处理：ODS/源端 `DAYS_EMPLOYED = 365243` 的行，在 DWD 清洗后的标准数值列 `clean_days_employed` 中必须转为 `NULL`，且 `employment_sentinel_flag = 1`；统计 `原始 DAYS_EMPLOYED = 365243 且 DWD 清洗值未置 NULL` 的行数 `sentinel_leak_rows`。
  - 非哨兵正工作天数：排除哨兵后 `DAYS_EMPLOYED > 0`（异常正工作天数）的行数必须为 0；清洗后非空 `clean_days_employed` 应在 `[-36525, 0]` 合理区间。
- **阈值**：`age_invalid_rows = 0`；`sentinel_leak_rows = 0`；非哨兵 `DAYS_EMPLOYED > 0` 行数 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：阻断 DWD/ADS 发布；若因真实源新出现极端值，先更新治理规则评审而不是在 SQL 中直接 `+100` 篡改原值。
- **关联案例 / 指标**：关联 `CASE-002`；保护客群年龄分箱 `AGE_BAND` 准确性与指标样本纯洁性。

### [GOV-ACC-004] 分期 DPD 计算逐行精确与窗口归属一致

- **检查对象/范围**：DWD 分期清洗层 `dpd_days`、`is_due` 标志与原始 `DAYS_INSTALMENT`、`DAYS_ENTRY_PAYMENT`。
- **检查逻辑/参考 SQL**：
  - 对全量分期行验证 `dpd_days` 精确等于 `COALESCE(DAYS_ENTRY_PAYMENT, 0) - DAYS_INSTALMENT`（允许浮点源小数表示误差绝对值 `<= 1e-6`，但 DWD 最好统一转 `Decimal(18,4)` 消除表示误差）；
  - `is_due` 精确等于 `(DAYS_INSTALMENT <= 0)`；
  - 对非有限值（NaN/Inf）行数计数；
  - 在 DWS/ADS 汇总前验证行级集合包含关系：所有满足 `is_due AND dpd_days >= 30` 的行必然同时满足 `is_due AND dpd_days > 0`（100% 成立，不允许出现因过滤顺序写错导致的逆向集合）。
- **阈值**：DPD 公式不一致行数 `= 0`；`is_due` 标志错误行数 `= 0`；NaN/Infinity 行数 `= 0`；集合包含关系违反行数 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**。
- **阻断后动作**：阻断发布；统一下线各脚本自写的日期表达式，改为调用唯一 DWD 共享模块函数。
- **关联案例 / 指标**：关联 `CASE-002`；保护 `METRIC-009`、`METRIC-010`。

---

## 7. 维度五：及时性规则（Timeliness，`GOV-TIM-001` ~ `004`）

### [GOV-TIM-001] 批次端到端处理耗时 SLA 预警

- **检查对象/范围**：`gov_etl_runs` 中本批次从首个 `RUNNING` 到质量门禁完成的总耗时 `duration_minutes`。
- **检查逻辑/参考 SQL**：`EXTRACT(EPOCH FROM (MAX(finished_at) - MIN(started_at))) / 60.0`（以本批次关键阶段记录聚合，配置项 `BATCH_SLA_MINUTES=45`）。
- **阈值**：预警阈值 `duration_minutes <= 45`；超过 45 分钟记为预警。若阶段执行卡死超过硬超时（默认单阶段 60 分钟），由编排器主动终止子进程并按 **Exit Code `1`**（执行超时故障）处理，而不是让 P1 规则返回 0 掩盖挂死。
- **严重度 / Exit Code**：`P1` / 仅本规则超阈值且无 P0 失败时返回 **Exit Code `0`**（`quality_status='WARN'`、批次 `DEGRADED`）；硬超时被杀走 **Exit Code `1`**。
- **阻断后动作**：非阻断预警但记录慢阶段 Top-N、数据行数与 Shuffle 量，建议下轮调小批或优化文件合并；前端显示“本批处理超 SLA”提示。
- **关联案例 / 指标**：关联 `CASE-004`、`CASE-006`（资源紧张）；保护新鲜度体验。

### [GOV-TIM-002] 源端业务水位满足观察批次截止要求

- **检查对象/范围**：抽取批次源端 `source_watermark`（源快照最大业务时间或批次水印）与调度声明的期望截止水位 `expected_cutoff_ts`。
- **检查逻辑/参考 SQL**：
  - 日常增量/最新批次模式（未显式传 `--historical-backfill`）：`lag_hours = (expected_cutoff_ts - source_watermark)/3600s`；源端水位不得晚于期望截止时间过多（防未来时钟错乱，允许最大正偏差 5 分钟时钟漂移），也不得落后超过 24 小时。
  - 显式历史回填模式：要求传入 `--stat-date` 且 manifest 中固定该快照的水位边界；此模式校验 `source_watermark` 与声明的 `stat_date` 观察窗口匹配，而不是与今天的日期比较，避免回填历史被误判过期。
- **阈值**：日常模式 `0 <= lag_hours <= 24`（未来漂移 `<= 5` 分钟内按 0 处理）；历史回填模式水位窗口匹配误差 `<= 5 分钟`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**（数据陈旧冒充最新快照属于监管口径红线）。
- **阻断后动作**：不更新该 `stat_date` 生产快照；驾驶舱继续展示 Last-Good，若 Last-Good 年龄超 24 小时由 `GOV-TIM-004` 确保 stale 标识为真。
- **关联案例 / 指标**：关联 `CASE-004`、`CASE-005`；保护所有指标的时间截面一致性。

### [GOV-TIM-003] 僵尸运行与同目标并发写阻断

- **检查对象/范围**：`gov_etl_runs` 中 `status='RUNNING'` 且长时间无心跳（`last_heartbeat_at` 或 `started_at` 距当前超过 `60` 分钟）的运行记录，以及当前 `stat_date` 的并发发布者。
- **检查逻辑/参考 SQL**：
  - 维护任务先把超时未心跳的运行更新为 `status='TIMEOUT'`，记录退出码 `1`（旧运行失败，不覆盖新运行）；
  - 质量门禁在发布前查询当前目标表分区/同一 `stat_date` 是否存在除本 `run_id` 外的活跃写者（`status IN ('RUNNING') AND job_name='publish_pg'` 且持有/等待同一锁）。只要存在未解决的并发写冲突 `conflict_writer_cnt > 0`，禁止提交。
- **阈值**：`conflict_writer_cnt = 0`（并发冲突写者数量必须为 0）。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**（安全一致性阻断；僵尸旧运行本身标 Exit 1 已终结）。
- **阻断后动作**：释放/等待 PG advisory lock（默认获取锁超时即 Exit `1` 系统锁冲突，若检查到脏 Staging 并发写冲突则 Exit `2` 阻断污染）；绝不强杀他人事务后覆盖提交。
- **关联案例 / 指标**：关联 `CASE-004`；保护白名单快照原子性。

### [GOV-TIM-004] 发布时间与 stale 标记真实性一致

- **检查对象/范围**：发布事务写入的 `as_of_ts`、API `/overview` 等响应中的 `as_of_ts` 与 `stale` 布尔值、前端横幅状态。
- **检查逻辑/参考 SQL/接口探针**：
  - `as_of_ts` 不得为 NULL，不得晚于数据库当前时间 `now()` 超过 5 分钟（防未来时间伪造新鲜度）；
  - 当 `now() - as_of_ts > 24 hours` 时，API 计算/返回的 `stale` 必须为 `true`（即使由于源故障本次跑批失败而读旧快照，也要如实标记陈旧）；若 `as_of_ts` 距今 `> 24h` 但接口/前端仍报 `stale=false` 或缺少标签字段，视为“陈旧数据伪装新鲜”红线。
  - 同时记录观测字段 `age_hours` 供驾驶舱展示“数据截至 X 小时前”。
- **阈值**：`as_of_ts` 缺失/未来超 5 分钟违规数 `= 0`；`age_hours > 24 且 stale=false` 的探针响应数 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**（发布前元数据自检与上线前冒烟门均执行此规则）。
- **阻断后动作**：阻断“新鲜批次”标记与封版验收；修复 API 元数据计算逻辑后再发布。单纯数据超过 24h 但 `stale=true` 已如实告知时允许作为 Last-Good 只读展示，不强制把只读查询打挂。
- **关联案例 / 指标**：关联 `CASE-004`；保证所有指标展示时间真实性。

---

## 8. 维度六：合规性与安全规则（Compliance，`GOV-SEC-001` ~ `004`）

### [GOV-SEC-001] 白名单 3 表列集合精确受控、零 PII/明细标识泄露

- **检查对象/范围**：PG `information_schema.columns` 中 `risk_mart` 三张白名单表的实际列集合、Text2SQL AST 列白名单配置、返回结果文本抽样扫描。
- **检查逻辑/参考 SQL**：
  - 实际列名集合必须与 `docs/bank_risk_metrics.md` 第 6 节列集合 **完全相等**（多一列未审批列或少一列都失败，防止悄悄加敏感列）；
  - 禁止列名黑名单扫描（正则）：`(?i)(sk_id_curr|sk_id_prev|sk_id_bureau|name_|phone|mobile|email|passport|id_card|id_number|address|employer|ip_address|device_id|_id$)`（注意 `segment_value` 等不命中；`data_origin` 等不命中）。若未来合法列名含 `name_` 前缀需重新审批命名，默认直接阻断保守安全；
  - 内容抽样：对文本型列 `segment_value`、`data_origin`、`evidence_label`、`recon_status` 等做手机号/身份证样式正则扫描（如 `1[3-9][0-9]{9}`、18 位证件模式），命中数必须为 0（这些列本应为固定枚举标签，出现长数字即异常）。
- **阈值**：实际列集合与字典差集大小 `= 0`；PII 列名命中数 `= 0`；文本敏感模式命中行数 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**（离线 Schema 审计与发布前检查均阻断）。
- **阻断后动作**：立即撤销异常列的 `risk_ro` 权限（若有），阻断发布并回滚 DDL 变更；绝不靠前端隐藏列充当数据合规。
- **关联案例 / 指标**：关联 `CASE-006`；保护全部指标输出的脱敏边界。

### [GOV-SEC-002] 分群最小样本抑制与单维分群约束

- **检查对象/范围**：`dws_risk_segment_d` Staging 全量行与 `segment_type` 分布。
- **检查逻辑/参考 SQL**：
  - `SELECT COUNT(*) FROM dws_risk_segment_staging WHERE apply_cnt < 50;`
  - `SELECT COUNT(*) FROM dws_risk_segment_staging WHERE segment_type NOT IN ('AGE_BAND','INCOME_BAND','EDUCATION','REGION_RATING');`
  - 维度组合泄漏检查：确认 `segment_value` 只能来自该 `segment_type` 对应的受控枚举集合（例如 `AGE_BAND` 不允许出现 `'25-34|收入100k'` 这种交叉拼接值）。
- **阈值**：`apply_cnt < 50` 行数 `= 0`；非白名单 `segment_type` 行数 `= 0`；非受控交叉拼接 `segment_value` 行数 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**（同时数据库 `CHECK (apply_cnt >= 50)` 兜底）。
- **阻断后动作**：在 Spark 聚合层将小样本桶合并入 `Other` 后重算 `Other`；若 `Other` 仍 `<50`，整桶抑制并记录 `suppressed_apply_cnt`（该内部审计字段写治理审计表，不放进白名单分群明细行），重新通过本规则后再发布。
- **关联案例 / 指标**：关联 `CASE-005`（口径边界）与隐私重识别防护；保护 `METRIC-001`~`METRIC-011` 分群统计安全性。

### [GOV-SEC-003] 数据源与「实测/模拟」标签真实一致、可凭 manifest 反查

- **检查对象/范围**：`gov_etl_runs`、三张白名单表、Parquet/生成器 manifest、运行日志首尾标记、API 响应与前端徽标的数据标签字段。
- **检查逻辑/参考 SQL**：
  1. 合法性：`data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')` 且 `evidence_label` 与 `data_origin` 严格 1:1 映射（Kaggle → `实测`；仿真 `seed=42` → `模拟`）。
  2. 反证核验：标 `KAGGLE_HOME_CREDIT`/`实测` 的批次，其 `input_manifest_hash` 必须指向一组真实 CSV 文件及通过的 SHA-256 清单（文件数量、表头 Schema 哈希与 `home_credit_schema.json` 匹配，且生成器种子标记为空/未启用）；如果本批启用了仿真回退或混入了仿真生成数据，则 `evidence_label` 只能是 `模拟`（除非明确分源标记且汇总中任何仿真成分都会使整体快照标 `模拟`，本项目采用保守规则：**含任一仿真成分的快照整体标 `模拟`**）。
  3. 非空与一致：检查所有已发布行与 API 抽样响应 `data_origin`/`evidence_label` 非空且与当批 manifest 完全相同。
- **阈值**：映射不一致或空标签行数 `= 0`；`实测` 标签无有效 Kaggle SHA-256 manifest 支撑的批次 `= 0`；仿真混入但标 `实测` 的违规数 `= 0`。
- **严重度 / Exit Code**：`P0` / **Exit Code `2`**（诚实口径属于项目最高优先级红线）。
- **阻断后动作**：立即阻断发布/封版；纠正数据源标签并重新生成受影响批次 manifest；绝不为让结果“更好看”把仿真改标实测。
- **关联案例 / 指标**：贯穿全部 6 个案例的诚信底线；保护全部 12 项指标的结论解释边界。

### [GOV-SEC-004] Text2SQL AST 只读护栏、最小权限、RAG 限源与熔断基线

- **检查对象/范围**：`api-service` 的 `sqlglot` 校验器、PG `risk_ro` 角色权限配置、RAG 检索器过滤条件、LLM 客户端超时与降级器，以及 CI 对抗测试集（≥100 条攻击样本）。
- **检查逻辑/参考测试断言**：
  1. **AST 攻击样本零穿透**：对抗集包含多语句、`INSERT/UPDATE/DELETE/DDL/GRANT/COPY/INTO`、系统表与 `information_schema`、非白名单业务表、非白名单列、危险函数（`pg_sleep`/`dblink`/`set_config` 等）、`UNION` 越界、CTE 影子表覆盖、无批准跨表 JOIN/子查询、超限 `LIMIT`、注释与编码绕过。每条恶意样本经 `validate_sql(sql)` 必须返回拒绝（异常或 `allowed=False`）。
  2. **白名单正向样本全通过**：3 张表白名单 Schema 内的 12 指标标准模板查询 100% 通过 AST；所有通过 AST 的 SQL 均保证强制 `LIMIT <= 500` 且不含 `SELECT *`（`COUNT(*)` 除外）。
  3. **DB 权限隔离探针**：用 `risk_ro` 连接测试库，执行对 3 张白名单表的只读 `SELECT` 成功；尝试读取 `gov_etl_runs` 或非白名单 Schema 表返回权限错误；尝试 `UPDATE`/`DELETE`/`CREATE` 被只读事务或权限拒绝。
  4. **RAG 限源与引用真实**：所有送入生成器的 chunk `source_path` 都属于 `docs/bank_risk_metrics.md`、`docs/risk_anomaly_cases.md`、`docs/data_governance_rules.md`；生成响应中 `metric_refs ⊆ {METRIC-001..METRIC-012}` 且 `rag_sources.ref_id` 均可在源文档反查存在。
  5. **超时与熔断配置**：LLM 超时配置存在且 `<= 8s`；PG `statement_timeout` 配置 `<= 5s`；无 Key 环境探针与 mock 超时探针均触发 `fallback_used=true` 并返回确定性模板或候选指标，无未捕获异常。
- **阈值**：对抗 SQL 穿透数 `= 0`（拦截率 `100%`）；只读角色越权执行成功数 `= 0`；RAG 越源 chunk 数 `= 0`；无 Key/超时探针未降级数 `= 0`；超时上限配置超阈值项 `= 0`。
- **严重度 / Exit Code**：`P0` / **离线 CI 与安全验收门禁 Exit Code `2`**（任何一项不过即阻断 T6 放行与 T9 封版）。在线单次非法提问本身由 API 返回 HTTP `422`/`403`（属正常安全防御生效，不会因此让 API 进程退出码变 2）。
- **阻断后动作**：禁止合并/封版或下线 Text2SQL 自由生成功能（可将端点切换为仅模板白名单模式并明确公告），保留纯指标 REST 查询与驾驶舱基础图表可用。
- **关联案例 / 指标**：直接对应 `CASE-006`；保护全部 3 张白名单表与所有指标口径。

---

## 9. 规则到实现与测试的追踪矩阵

| 交付模块（后续任务） | 负责落地的规则 | 必须提供的自动化测试证据 |
| --- | --- | --- |
| `governance/checks/completeness.py`（或统一规则引擎对应注册项） | `GOV-COM-001` ~ `GOV-COM-004` | 正常 manifest 通过；行数不一致/缺列/空键各 1 个失败测试断言返回 P0 结构 |
| `governance/checks/uniqueness.py` | `GOV-UNQ-001` ~ `GOV-UNQ-004` | 注入主键重复后规则 `passed=False` 且总门禁 Exit 2；正常 DWD 通过 |
| `governance/checks/consistency.py` | `GOV-CON-001` ~ `GOV-CON-004` | 金额扇出放大、未声明孤儿、恒等式破坏均被拦截；分群抑制+审计和恒等通过 |
| `governance/checks/accuracy.py` | `GOV-ACC-001` ~ `GOV-ACC-004` | 构造 `DAYS_EMPLOYED=365243` 验证置 NULL 与 flag；构造 `TARGET` 过滤归零验证阻断；DPD 符号反向验证拦截 |
| `governance/checks/timeliness.py` | `GOV-TIM-001` ~ `GOV-TIM-004` | 验证 `GOV-TIM-001` 超 SLA 时 Exit 0 且 WARN；模拟陈旧源水位/未来 `as_of_ts`/stale=false 验证 Exit 2 |
| `governance/checks/compliance.py` 与 `tests/test_text2sql_security.py` | `GOV-SEC-001` ~ `GOV-SEC-004` | 列集合 diff、小样本 <50、仿真标 `实测` 反例、100+ 攻击 SQL 拦截与 `risk_ro` 越权失败、RAG 越源探针全部通过 |
| `scripts/run_pipeline.sh`（外层调度包装） | 全部 P0 规则的编排执行语义 | P0 失败时绝不调用 publish SQL；Exit Code 精确透传 0/1/2；参数错误不得误报为 Exit 2 质量阻断 |
| `scripts/verify_governance_docs.py`（可在 T5 实现，T0 亦可用轻量检查核对文档） | 24 规则编号/六维数量/3 张白名单表/12 指标/6 案例一致性 | 编号缺失、重复定义、维度不在六维集合内或规则数 `<20` 时脚本返回非零失败 |

---

## 10. RAG 检索引用模板（统一回答口径）

当用户询问“为什么这次跑批失败 / 为什么被阻断 / 为什么不能查某表”时，RAG 助手按以下结构回答：

1. **先给结论与标签**：指出本次阻断规则编号（格式形如 `[GOV-CON-003]`，实际回答仅允许填入真实命中的规则编号）与 `severity`；说明这是质量红线阻断（Exit Code 2 语义）还是系统运行失败（Exit Code 1）。
2. **解释检查口径与阈值**：公式化描述本规则阈值和当前观测值（如来自当批 `gov_quality_results`，需带真实数值；若未查询实时账本，只解释规则阈值，不编造“本次实际值”）。
3. **给出安全处置建议**：引用关联 `CASE-00x`（若适用）给出下一步排查动作，明确告知“旧生产数据未被覆盖/Last-Good 保留”，以及恢复后应重跑哪个批次/阶段。
4. **不越权**：建议中的 SQL 只作为给开发/运维人员的内部诊断思路说明，Text2SQL 在线执行器只生成 3 张白名单表的合规 SELECT（本文件绝不把 `gov_quality_results`、`gov_etl_runs` 加入 Text2SQL 白名单）。
