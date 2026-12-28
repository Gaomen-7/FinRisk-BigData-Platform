# 银行零售信贷风控指标口径字典与白名单表 Schema

- 文档编号：`METRIC-DICT-v1.0`
- 版本：`v0.1.0-T0`
- RAG 定位：**本文件是白名单 Text2SQL 唯一的指标公式、业务口径与可查询表/列映射来源**（检索编号范围：`METRIC-001` ~ `METRIC-012`）。案例文档与治理规则文档只能辅助解释异常原因或质量状态，不能替代本文件生成新公式。
- 数值性质声明：本文件中的数值阈值（如最小样本 50、金额容差等）为治理设计参数；未列出任何已测业务指标值。后续计算结果若来自 Kaggle 原始脱敏 CSV 标 **`实测`**，若来自 `seed=42` 仿真生成器一律标 **`模拟`**。

---

## 1. 统一统计范围与符号约定

### 1.1 观察窗口与 `stat_date` 的真实含义

1. **标签样本约束**：Home Credit 的 `application_train.csv` 含标签列 `TARGET`；测试集 `application_test.csv`（若未来单独引入）`TARGET` 为空，**严禁混入违约率分母**。本项目默认只在有标签快照集合 `A` 上计算 `METRIC-001`~`METRIC-011`。
2. **观察锚点 `D0`**：Kaggle Home Credit 大量使用相对申请日的负整数天数（如 `DAYS_BIRTH`、`DAYS_CREDIT`、`DAYS_INSTALMENT`，申请当日为 `0`，过去更早为更负值）。本项目把快照基准日记作相对日 `0`（`D0`）。
3. **`stat_date` 口径诚实性**：原始 Home Credit 主表没有逐笔真实申请日历日期字段，因此 `stat_date` 定义为**批次业务观察快照日**（由调度参数显式传入，如 `--stat-date 2026-12-31`，写入日期分区），而不是每笔合同的实际放款日。跨批次趋势表示“不同观察批次快照的组合指标变化”；只有在外部补充真实放款日期字段后，才可称为放款月口径趋势。该限制必须在 API 元数据说明与 README 局限中同步说明。

### 1.2 数据集集合定义（防 1:N 扇出的数学边界）

- **`A`（申请主集合）**：当前批次 DWD 去重后的有标签申请客户快照，粒度为 `SK_ID_CURR`（一客户一行），约束 `TARGET IN (0, 1)` 且 `AMT_CREDIT > 0`。
- **`B`（征信子集合）**：`bureau` 去重（`SK_ID_BUREAU` 唯一）后，`SK_ID_CURR ∈ A.SK_ID_CURR` 的征信记录集合。
- **`P`（历史申请子集合）**：`previous_application` 去重（`SK_ID_PREV` 唯一）后，`SK_ID_CURR ∈ A.SK_ID_CURR` 的历史申请记录集合。
- **`I_due`（到期分期子集合）**：`installments_payments` 关联到 `A.SK_ID_CURR` 且满足 **`DAYS_INSTALMENT <= 0`**（观察锚点 `D0` 前已到期应还）的记录集合。未到期分期（`DAYS_INSTALMENT > 0`）不计入逾期率分母，避免把未来账单当逾期。
- **分期逾期天数 `DPD`**：对 `I_due` 内记录定义
  \[
  DPD = \operatorname{COALESCE}(\textit{DAYS\_ENTRY\_PAYMENT},\,0) - \textit{DAYS\_INSTALMENT}
  \]
  逻辑依据：实付日晚于应还日（相对天数更大，例如应还 `-20`、实付 `-15`）时差值为正，即逾期 5 天；若到期未付（`DAYS_ENTRY_PAYMENT IS NULL`），以锚点 `0` 计算截至 `D0` 已拖欠天数。未逾期提前还款会得到负值，判定逾期时只用 `DPD > 0` / `DPD >= 30`，原始 DPD 值保留审计。

### 1.3 通用精度、单位与标签规则

- 比率类列统一存 **小数比例**（`0.045` 表示 `4.5%`，前端或文案格式化为百分比时乘 100），不得同一列混存 `4.5` 与 `0.045`。
- 金额单位沿用 Home Credit 原数据计价单位，不在无证据情况下改写成具体人民币金额；跨源币种混算被治理规则禁止。
- 所有 3 张白名单表都包含三列标签与时间戳：`data_origin`（`KAGGLE_HOME_CREDIT` 或 `SYNTHETIC_HOME_CREDIT_SEED42`）、`evidence_label`（`实测` 或 `模拟`）、`as_of_ts`（该快照通过质量门禁并原子发布的 UTC 时间）。
- 分群查询若同时包含多个分群值，默认按 `apply_cnt DESC, segment_value ASC` 排序；无 `LIMIT` 时由服务端强制附加安全上限。

---

## 2. 12 项指标总览（RAG 快速路由表）

| 指标编号 | 指标编码 / 白名单列名 | 指标名称 | 单位/取值域 | 来源表集合 | 支持粒度 |
| --- | --- | --- | --- | --- | --- |
| METRIC-001 | `apply_cnt` | 申请客户数 | 户，非负整数 | `A`（application） | 组合总览、客群分群 |
| METRIC-002 | `default_cnt` | 目标违约客户数 | 户，非负整数 | `A`（application.TARGET） | 组合总览、客群分群 |
| METRIC-003 | `default_rate` | 目标违约率（不良样本率） | 小数比例 `[0,1]` | `A`（application.TARGET） | 组合总览、客群分群 |
| METRIC-004 | `avg_credit_amt` | 户均授信额度 | 原计价单位金额，`>=0` | `A`（application.AMT_CREDIT） | 组合总览、客群分群 |
| METRIC-005 | `cash_loan_rate` | 现金贷合同占比 | 小数比例 `[0,1]` | `A`（application.NAME_CONTRACT_TYPE） | 组合总览、客群分群 |
| METRIC-006 | `annuity_income_ratio` | 年金收入负担比（组合口径） | 无量纲比值，`>=0` | `A`（AMT_ANNUITY / AMT_INCOME_TOTAL） | 组合总览、客群分群 |
| METRIC-007 | `bureau_active_per_client` | 户均征信在贷账户数 | 个/户，`>=0` | `B` + `A`（bureau.CREDIT_ACTIVE） | 组合总览、客群分群 |
| METRIC-008 | `bureau_overdue_client_rate` | 征信当前逾期客户占比 | 小数比例 `[0,1]` | `B`（bureau.CREDIT_DAY_OVERDUE） | 组合总览、客群分群（限有征信覆盖分母） |
| METRIC-009 | `instalment_dpd_pos_rate` | 到期分期逾期期数占比（DPD>0） | 小数比例 `[0,1]` | `I_due`（installments_payments） | 组合总览、客群分群 |
| METRIC-010 | `instalment_dpd30_rate` | 到期分期 M1+ 占比（DPD≥30） | 小数比例 `[0,1]` | `I_due`（installments_payments） | 组合总览、客群分群 |
| METRIC-011 | `prev_refuse_rate` | 历史申请拒绝率 | 小数比例 `[0,1]` | `P`（previous_application.NAME_CONTRACT_STATUS） | 组合总览、客群分群 |
| METRIC-012 | `recon_diff_rate` | 跨源链路累计对账差异率（笔数口径） | 小数比例 `[0,1]` | 对账账本（`ads_recon_check_d`） | **仅组合总览/对账查询**；不支持人群分群 |

---

## 3. 逐项指标精确定义（`METRIC-001` ~ `METRIC-012`）

### [METRIC-001] 申请客户数（`apply_cnt`）

- **业务定义**：在指定观察快照批次中，纳入统计的去重后有标签申请客户总数。用于衡量样本池规模，是 `METRIC-003`、`METRIC-005`、`METRIC-007` 的分母。
- **统计粒度与过滤**：`A`；按 `SK_ID_CURR` 去重；仅 `TARGET IN (0,1)`；分群场景附加 `segment_type` / `segment_value` 条件。
- **标准计算表达式**：
  - SQL（总览）：`SELECT COUNT(DISTINCT SK_ID_CURR) AS apply_cnt FROM dwd_application WHERE stat_date = :stat_date AND TARGET IN (0,1);`（DWD 已保证一客户一行时可等价 `COUNT(*)`）。
  - ADS 落库列：`risk_mart.ads_portfolio_risk_d.apply_cnt`；DWS 分群落库列：`risk_mart.dws_risk_segment_d.apply_cnt`。
- **白名单表来源与依赖列**：输入 `application.SK_ID_CURR`、`application.TARGET`；白名单查询列 `apply_cnt`。
- **风险解读方向**：本身无好坏方向，用于判断样本规模、占比置信度与最小样本抑制（分群已发布行要求 `apply_cnt >= 50`）。
- **常见误用与排查**：把 bureau 行数直接当申请客户数会造成数量级虚高（参见 `CASE-001`）；把未标注测试客户混入会改变总体口径。

### [METRIC-002] 目标违约客户数（`default_cnt`）

- **业务定义**：`A` 中 Home Credit 给定目标标签 `TARGET = 1` 的去重申请客户数。`TARGET` 是公开数据集定义的违约目标标签，不自行改写为银行内部核销口径。
- **统计粒度与过滤**：`A`；`TARGET = 1`；按 `SK_ID_CURR` 去重。
- **标准计算表达式**：`SUM(CASE WHEN TARGET = 1 THEN 1 ELSE 0 END)`（在客户唯一粒度等价 `SUM(TARGET)`）。
- **白名单表来源与依赖列**：输入 `application.TARGET`；输出 `ads_portfolio_risk_d.default_cnt` 与 `dws_risk_segment_d.default_cnt`。
- **风险解读方向**：需结合 `METRIC-001` 看比例；单看绝对户数会随样本规模扩大而上升。
- **常见误用与排查**：关联子表后再 `SUM(TARGET)` 会把同一违约客户重复累加（`CASE-001`）；必须先聚合回客户粒度再汇总。

### [METRIC-003] 目标违约率 / 不良样本率（`default_rate`）

- **业务定义**：`A` 中 `TARGET = 1` 客户数占全部纳入统计申请客户数的比例，反映样本组合目标违约水平。
- **统计粒度与过滤**：分母为 `apply_cnt`（`METRIC-001`），分子为 `default_cnt`（`METRIC-002`）；若 `apply_cnt = 0` 返回 `NULL` 并触发质量检查（生产白名单发布要求分母 > 0，故正式快照不出现 0 除结果）。
- **标准计算表达式**：
  \[
  \textit{default\_rate} = \frac{\textit{default\_cnt}}{\max(\textit{apply\_cnt},\,1)}
  \]
  工程实现使用 `CAST(default_cnt AS NUMERIC) / NULLIF(apply_cnt, 0)`，同时验证 `0 <= default_rate <= 1`。
- **白名单表来源与依赖列**：输出列 `default_rate`（总览与分群表同名）；校验恒等式 `default_rate ≈ default_cnt / apply_cnt`（容差 `1e-6`）。
- **风险解读方向**：越高表示样本目标违约比例越高；跨分群比较时需同时观察分群样本量与业务可解释性，不能仅凭小样本率下授信结论。
- **常见误用与排查**：把存储值 `0.05` 二次除以 100，或把 `5`（百分数）写入 `0.05` 字段造成 100 倍偏差；关联明细后直接 `AVG(TARGET)` 会按合同/期数加权失真（`CASE-001`）。

### [METRIC-004] 户均授信额度（`avg_credit_amt`）

- **业务定义**：`A` 中非空 `AMT_CREDIT` 客户的平均授信/合同金额（Home Credit 字段 `AMT_CREDIT`）。作为规模与敞口强度指标。
- **统计粒度与过滤**：`A` 且 `AMT_CREDIT IS NOT NULL`；分母为该范围内非空金额记录数（在 DWD 质量红线保证 `AMT_CREDIT` 无缺失时等于 `apply_cnt`）。
- **标准计算表达式**：`SUM(AMT_CREDIT) / NULLIF(COUNT(AMT_CREDIT), 0)`（结果精度保留 4 位小数入库）。
- **白名单表来源与依赖列**：输入 `application.AMT_CREDIT`；输出列 `avg_credit_amt`（总览与分群表同名）。
- **风险解读方向**：反映单户风险暴露规模，需与违约率、产品类型结构联合解读；额度高不必然等于违约率高。
- **常见误用与排查**：1:N JOIN 后直接 `SUM(AMT_CREDIT)` 或 `AVG(AMT_CREDIT)` 会按子表行数加权重复，尤其高额客户子记录更多时严重偏高（`CASE-001`）。

### [METRIC-005] 现金贷合同占比（`cash_loan_rate`）

- **业务定义**：`A` 中合同类型 `NAME_CONTRACT_TYPE = 'Cash loans'` 的申请客户数占 `apply_cnt` 的比例（另一标准枚举为 `'Revolving loans'`）。用于刻画组合产品形态结构。
- **统计粒度与过滤**：`A`；精确匹配 Kaggle 标准枚举 `'Cash loans'`（DWD 清洗首尾空格，但不做模糊词干猜测）。
- **标准计算表达式**：`COUNT(*) FILTER (WHERE NAME_CONTRACT_TYPE = 'Cash loans')`（或 `SUM(CASE WHEN ... THEN 1 ELSE 0 END)`）除以 `NULLIF(apply_cnt, 0)`。
- **白名单表来源与依赖列**：输入 `application.NAME_CONTRACT_TYPE`；输出列 `cash_loan_rate`（总览与分群表同名）。
- **风险解读方向**：结构性指标，需结合组合分布漂移解读；本身无绝对“越低越好”的监管结论。
- **常见误用与排查**：把 `Revolving loans` 拼写大小写不符或翻译词直接写 SQL 导致 0；RAG 必须使用受控枚举值参数。

### [METRIC-006] 年金收入负担比（组合口径，`annuity_income_ratio`）

- **业务定义**：有效配对样本上的贷款年金总额与月收入总额之比，衡量还款年金相对收入的组合负担强度。注意它是**总额之比（收入加权组合口径）**，不是逐户比值的简单算术平均，也不是监管意义上包含全部外债的 DTI。
- **统计粒度与过滤**：`A` 中同时满足 `AMT_ANNUITY IS NOT NULL`、`AMT_INCOME_TOTAL IS NOT NULL` 且 `AMT_INCOME_TOTAL > 0` 的记录。分母有效金额和为 0 时返回 `NULL` 并触发质量规则复核。
- **标准计算表达式**：
  \[
  \textit{annuity\_income\_ratio} = \frac{\sum \textit{AMT\_ANNUITY}\;\text{（满足过滤条件的配对样本）}}{\sum \textit{AMT\_INCOME\_TOTAL}\;\text{（同一配对样本集）}}
  \]
- **白名单表来源与依赖列**：输入 `application.AMT_ANNUITY`、`application.AMT_INCOME_TOTAL`；输出列 `annuity_income_ratio`（总览与分群表同名）。
- **风险解读方向**：数值越高通常代表既定年金相对申报收入越重；因未含其他机构月供且收入存在申报/极端值偏差，只作风险代理指标，不能单独拒绝授信。
- **常见误用与排查**：忽略 `AMT_ANNUITY` 原始缺失（约 1% 量级，按实际 manifest 记录）造成分子分母样本集不一致；把 `365243` 或收入极端离群值未经标识直接解释（参见 `GOV-ACC-003`）；外推为“全口径负债收入比”。

### [METRIC-007] 户均征信在贷账户数（`bureau_active_per_client`）

- **业务定义**：`B` 中 `CREDIT_ACTIVE = 'Active'` 的征信信贷账户去重数，除以全体申请客户数 `apply_cnt`（无征信记录的客户在贷账户按 0 计入，避免仅统计有征信者带来的选择偏差）。
- **统计粒度与过滤**：分子按 `SK_ID_BUREAU` 去重统计活跃账户数；分母为 `A` 的客户数（不是 `B` 的去重客户数）。
- **标准计算表达式**：`COUNT(DISTINCT CASE WHEN CREDIT_ACTIVE = 'Active' THEN SK_ID_BUREAU END)`（在客群预聚合后映射到客户并回挂 `A`），再除以 `NULLIF(apply_cnt, 0)`。
- **白名单表来源与依赖列**：输入 `bureau.SK_ID_BUREAU`、`bureau.CREDIT_ACTIVE`；输出列 `bureau_active_per_client`（总览与分群表同名）。
- **风险解读方向**：值高提示样本在多家/多账户持有活跃信贷的复杂度或多头特征倾向，但 Kaggle 的 `bureau` 无机构唯一编码，`SK_ID_BUREAU` 是信贷记录标识，因此准确命名为“在贷账户数”而非未经证实的“贷款机构数”。
- **常见误用与排查**：不得把列名包装为“机构数”而实际查账户 ID；直接 COUNT 全量 bureau 行而不筛 `'Active'` 会把已关闭账户算入。受 `CASE-001` 关联方式影响。

### [METRIC-008] 征信当前逾期客户占比（`bureau_overdue_client_rate`）

- **业务定义**：在有外部征信覆盖的申请客户中，至少存在 1 笔征信记录当前逾期天数 `CREDIT_DAY_OVERDUE > 0` 的客户比例。分母限定为有征信覆盖客户，避免把“无征信数据”误判为“无逾期”。
- **统计粒度与过滤**：先按 `SK_ID_CURR` 聚合 `B`，得到 `bureau_covered_cnt = COUNT(DISTINCT B.SK_ID_CURR)`（其值不超过 `apply_cnt`），再统计其中 `MAX(CASE WHEN CREDIT_DAY_OVERDUE > 0 THEN 1 ELSE 0 END) = 1` 的客户数。若 `bureau_covered_cnt = 0` 返回 `NULL` 并标记不可计算。
- **标准计算表达式**：`bureau_overdue_client_cnt / NULLIF(bureau_covered_cnt, 0)`；`bureau_covered_cnt` 作为审计伴随列存入白名单表。
- **白名单表来源与依赖列**：输入 `bureau.SK_ID_CURR`、`bureau.CREDIT_DAY_OVERDUE`；输出列 `bureau_overdue_client_rate` 与分母审计列 `bureau_covered_cnt`（总览与分群表同名）。
- **风险解读方向**：越高说明有征信覆盖人群中的外部当前逾期普遍性越高；解读时必须同时报告覆盖率 `bureau_covered_cnt / apply_cnt`。
- **常见误用与排查**：把 `CREDIT_DAY_OVERDUE >= 0` 当逾期（0 是未逾期）；把分母写成全体申请数而在解释中声称“有征信客户逾期率”（分母不一致属口径错误）。

### [METRIC-009] 到期分期逾期期数占比（DPD>0，`instalment_dpd_pos_rate`）

- **业务定义**：在观察锚点 `D0` 前已到期的分期应还期次 `I_due` 中，发生拖欠（`DPD > 0`，含实付晚于应还与到期未付）的期次比例。按“期次”而非“客户”加权，反映还款执行纪律。
- **统计粒度与过滤**：`I_due`：`DAYS_INSTALMENT <= 0` 且 `SK_ID_CURR ∈ A.SK_ID_CURR`；按期次去重键（`SK_ID_PREV`、`NUM_INSTALMENT_NUMBER`、`NUM_INSTALMENT_VERSION`）去重。
- **标准计算表达式**：
  \[
  \textit{instalment\_dpd\_pos\_rate} = \frac{\sum_{i \in I_{due}} \mathbb{1}(DPD_i > 0)}{\operatorname{COUNT}(I_{due})}
  \]
- **白名单表来源与依赖列**：输入 `installments_payments.DAYS_INSTALMENT`、`DAYS_ENTRY_PAYMENT`；输出列 `instalment_dpd_pos_rate` 与分母审计列 `due_instalment_cnt`（总览与分群表同名）。
- **风险解读方向**：越高代表到期账单拖欠频度越高；由于以“期数”为权重，高账单数客户权重更大，不可直接称为“逾期客户率”。
- **常见误用与排查**：把 `DAYS_INSTALMENT - DAYS_ENTRY_PAYMENT` 写反导致逾期全部变负数（`CASE-002`）；纳入未来未到期账单稀释分母；用 `AVG(AMT_PAYMENT)` 代替期次计数。

### [METRIC-010] 到期分期 M1+ 占比（DPD≥30，`instalment_dpd30_rate`）

- **业务定义**：在到期分期期次 `I_due` 中，`DPD >= 30` 的严重逾期期次占比。此处项目明确把 **M1+（30 天及以上逾期）** 固定定义为 `DPD >= 30`（1 天至 29 天属早期拖欠）。所有文档与代码统一使用该边界，避免有的团队把 M1+ 理解为 `>30`。
- **统计粒度与过滤**：分母与 `METRIC-009` 完全相同，为 `due_instalment_cnt`；分子为 `I_due` 中 `DPD >= 30` 的去重期次数。
- **标准计算表达式**：`SUM(CASE WHEN DPD >= 30 THEN 1 ELSE 0 END) / NULLIF(due_instalment_cnt, 0)`。
- **白名单表来源与依赖列**：输入同 `METRIC-009`；输出列 `instalment_dpd30_rate`（总览与分群表同名）。
- **风险解读方向**：越高表示实质性严重还款违约暴露越高；正常情况下应满足 `instalment_dpd30_rate <= instalment_dpd_pos_rate`（若违反即触发数据/计算一致性检查）。
- **常见误用与排查**：把边界写成 `DPD > 30` 或 `DPD > 1`；符号反向导致严重逾期率为 0（`CASE-002`）；分母误用全部历史分期数（包含未到期）。

### [METRIC-011] 历史申请拒绝率（`prev_refuse_rate`）

- **业务定义**：`A` 对应客户的历史申请记录集合 `P` 中，`NAME_CONTRACT_STATUS = 'Refused'` 的申请笔数占全部去重历史申请笔数的比例，反映历史审批拒绝经历强度。
- **统计粒度与过滤**：`P` 按 `SK_ID_PREV` 去重；Kaggle 精确枚举值为 `'Refused'`、`'Approved'`、`'Canceled'`（源码单 L 拼写）、`'Unused offer'`。分母包含这些已记录状态的历史申请；若出现未知枚举计入异常并由 Schema 规则报告，不悄悄归并。
- **标准计算表达式**：`SUM(CASE WHEN NAME_CONTRACT_STATUS = 'Refused' THEN 1 ELSE 0 END) / NULLIF(COUNT(DISTINCT SK_ID_PREV), 0)`（前提是按 `SK_ID_PREV` 去重后无一对多放大）。
- **白名单表来源与依赖列**：输入 `previous_application.SK_ID_PREV`、`NAME_CONTRACT_STATUS`；输出列 `prev_refuse_rate` 与分母审计列 `prev_app_cnt`（总览与分群表同名）。
- **风险解读方向**：比例越高说明历史申请被拒相对频繁；需注意历史拒绝本身可能源于额度/产品不匹配，不等同当前客户必违约。
- **常见误用与排查**：把 `'Canceled'` 或 `'Unused offer'` 并入 `'Refused'`（会显著抬高指标且口径错误，参见 `CASE-003`）；把英文 `Cancelled`（双 L）写进 SQL 导致漏算或误配；分母只算 Approved 导致比例失真。

### [METRIC-012] 跨源链路累计对账差异率（笔数口径，`recon_diff_rate`）

- **业务定义**：针对同一 `stat_date` 已落库的链路对账记录（`MSSQL_TO_RAW`、`RAW_TO_DWD`、`DWD_TO_ADS` 三个互不重叠的链路环节，每个环节选定的核心记录对账规则 `RECON-ROW-CNT`），用各环节源端笔数与目标端笔数绝对差的总和除以源端笔数总和，衡量端到端流转过程的累计笔数损耗/差异强度。
- **统计粒度与过滤**：来源为 `ads_recon_check_d` 中 `stat_date = :stat_date AND recon_rule_code = 'RECON-ROW-CNT' AND source_system IN ('MSSQL_TO_RAW','RAW_TO_DWD','DWD_TO_ADS')`。各链路环节只统计一次核心记录流，避免同一环节重复规则重复加权。
- **标准计算表达式**：
  \[
  \textit{recon\_diff\_rate} = \frac{\sum \left|\textit{source\_cnt} - \textit{target\_cnt}\right|}{\operatorname{NULLIF}\left(\sum \textit{source\_cnt},\,0\right)}
  \]
  其中对每条明细 `cnt_diff` 的存储定义为有符号值 `source_cnt - target_cnt`；本指标分子取 `ABS(cnt_diff)` 之和。
- **白名单表来源与依赖列**：`ads_recon_check_d` 输入列 `source_cnt`、`target_cnt`、`cnt_diff`、`source_system`、`recon_rule_code`；总览冗余快照列 `ads_portfolio_risk_d.recon_diff_rate`；对账明细表本身不冗余该跨行汇总列，查询时按上述公式聚合。
- **风险解读方向**：0 为账实笔数完全一致；大于 0 表示链路存在未解释笔数差，监管对账场景需结合 `recon_status` 与治理阻断规则查看。**该指标描述数据链路质量，不描述客户信用好坏。**
- **常见误用与排查**：对三个环节笔数相减一次而非按环节绝对值求和（正负抵消掩盖差异）；把有符号 `SUM(cnt_diff)` 当差异率分子；试图在人群分群表中查询该列（`CASE-005`）。

---

## 4. RAG 指标路由与别名规范（防止口径幻觉）

检索与模板解析器按以下受控映射匹配，别名匹配采用确定性优先（编号精确命中 > 精确指标编码 > 长别名优先于短别名），歧义时返回候选列表而不猜公式：

| 指标编号 | 受控中文标准名 | 允许识别的常见别名/关键词 | 禁止自动替换为的近义概念 |
| --- | --- | --- | --- |
| METRIC-001 | 申请客户数 | 申请量、申请户数、进件客户数、样本量 | 放款金额、征信记录数 |
| METRIC-002 | 目标违约客户数 | 违约户数、坏客户数、TARGET=1 人数 | 逾期期次数、历史拒绝笔数 |
| METRIC-003 | 目标违约率 | 违约率、不良率、坏样本率、逾期率（无上下文时需澄清或优先目标违约率并说明口径） | 征信逾期占比、分期 DPD 占比 |
| METRIC-004 | 户均授信额度 | 平均授信额度、平均贷款额、户均合同金额 | 授信总额、平均放款余额（本 Schema 无贷款余额快照） |
| METRIC-005 | 现金贷合同占比 | 现金贷占比、Cash loans 占比、产品类型占比（提示默认现金贷） | 消费贷通过率、额度使用率 |
| METRIC-006 | 年金收入负担比 | 年金收入比、月供收入比（需注明仅贷款年金非全债务）、还款收入负担 | 全口径 DTI、负债率 |
| METRIC-007 | 户均征信在贷账户数 | 在贷账户均值、人均活跃信贷笔数、多头账户指标 | 机构数（无机构编码证据） |
| METRIC-008 | 征信当前逾期客户占比 | 外部征信逾期客户比例、bureau 逾期率、当前逾期客户占比 | 历史所有逾期客户占比、分期逾期期数率 |
| METRIC-009 | 到期分期逾期期数占比 | DPD>0 逾期率、分期拖欠率、账单逾期占比 | 逾期客户数占比 |
| METRIC-010 | 到期分期 M1+ 占比 | M1+ 逾期率、30 天以上逾期率、DPD30+ | 逾期 1 天以上率 |
| METRIC-011 | 历史申请拒绝率 | 历史拒绝率、拒绝率、Refused 占比、历史申请被拒比例 | 当前批次审批通过率（无当前审批状态全集） |
| METRIC-012 | 跨源链路累计对账差异率 | 对账差异率、账实差异率、链路对账差、跨源数据差异率 | 客户坏账率、模型误差率 |

**RAG 上下文拼装模板约束**：
1. 检索器根据问题返回 Top-K（K ≤ 4）块，每块携带 `ref_id`（如 `METRIC-003`）、`source_path`（恒为 `docs/bank_risk_metrics.md`）与内容哈希。
2. 给生成器/模板选择器的结构化上下文只允许包含：目标 `metric_id`、支持的目标表名、白名单列名、时间/分群过滤列、单位（小数比例还是金额）、分母审计列含义。
3. 当问题命中两个互相冲突的指标（如用户同时问“机构数”和“违约率”）且无法拆解为同一表单次聚合时，优先拆成两个独立白名单查询或返回澄清，禁止拼出笛卡尔 JOIN。

---

## 5. 白名单安全总则（仅以下 3 张表）

白名单 Text2SQL 仅开放 PostgreSQL `risk_mart` Schema 下三张脱敏聚合表：

1. `risk_mart.ads_portfolio_risk_d`（ADS 组合风险日快照总览）
2. `risk_mart.dws_risk_segment_d`（DWS 客群分群风险日汇总）
3. `risk_mart.ads_recon_check_d`（ADS 跨源链路监管对账日明细）

**硬约束**：
- SQL 生成器与 `sqlglot` 校验器只允许上述三个表名（可配置为不带 Schema 前缀的裸表名并绑定只读用户 `search_path = risk_mart`，任何 `pg_catalog`、`information_schema`、其他 Schema 或表名相似拼接一律拒绝）。
- 不提供 `SELECT *`（`COUNT(*)` 除外）；只选择第 6 节明确列出的列。
- 不包含 `SK_ID_CURR`、`SK_ID_PREV`、`SK_ID_BUREAU`、姓名、证件号、电话、详细地址、邮箱、雇主名称、经纬度等任何明细或可重识别字段；不含 Mongo 原始文本/设备指纹。
- 分群表强制最小单元样本量 `apply_cnt >= 50`（数据库 CHECK + ETL 合并/抑制双重保证）；低基数枚举合并为 `Other` 后若仍 `<50` 则抑制该行，不返回给查询端。
- 默认单表查询（P0 不支持自由跨表 JOIN/子查询），限制 `LIMIT <= 500`，数据库只读事务 + `statement_timeout = 5000ms`。

---

## 6. 三张白名单表 Schema 详细定义

### 6.1 表一：`risk_mart.ads_portfolio_risk_d`（ADS 组合风险日快照）

- **中文说明**：每日观察批次的整体零售信贷风险与对账概览，一行代表一个 `stat_date` 的最终过门禁快照。
- **粒度与主键**：`stat_date`（主键，每日保留一个最新已发布有效快照；同日新批次重跑在事务内整体替换，旧版本由快照归档表/审计日志追溯）。
- **指标支持**：`METRIC-001` ~ `METRIC-012` 全部支持。
- **禁止明细**：无任何客户/合同主键。

| 列名 | PostgreSQL 类型 | 可空 | 默认值/约束 | 业务含义与对应指标 |
| --- | --- | --- | --- | --- |
| `stat_date` | `DATE` | NO | PK | 观察快照业务日期（见 1.1 节口径说明） |
| `data_origin` | `VARCHAR(64)` | NO | CHECK ∈ (`KAGGLE_HOME_CREDIT`, `SYNTHETIC_HOME_CREDIT_SEED42`) | 数据源标签 |
| `evidence_label` | `VARCHAR(8)` | NO | CHECK ∈ (`实测`, `模拟`)，且与 `data_origin` 映射一致 | 实测/模拟标签 |
| `apply_cnt` | `BIGINT` | NO | `>= 0` | METRIC-001 申请客户数 |
| `default_cnt` | `BIGINT` | NO | `>= 0` 且 `<= apply_cnt` | METRIC-002 目标违约客户数 |
| `default_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-003 目标违约率（小数比例） |
| `avg_credit_amt` | `NUMERIC(20,4)` | NO | `>= 0` | METRIC-004 户均授信额度 |
| `cash_loan_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-005 现金贷合同占比 |
| `annuity_income_ratio` | `NUMERIC(16,8)` | YES | `>= 0`（分母无有效收入时为 NULL 并由质量门禁判定） | METRIC-006 年金收入负担比 |
| `bureau_active_per_client` | `NUMERIC(12,6)` | NO | `>= 0` | METRIC-007 户均征信在贷账户数 |
| `bureau_overdue_client_rate` | `NUMERIC(12,8)` | YES | `BETWEEN 0 AND 1` | METRIC-008 征信当前逾期客户占比（无征信覆盖时 NULL） |
| `instalment_dpd_pos_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-009 到期分期逾期期数占比（DPD>0） |
| `instalment_dpd30_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-010 到期分期 M1+ 占比（DPD≥30） |
| `prev_refuse_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-011 历史申请拒绝率 |
| `recon_diff_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-012 跨源链路累计对账差异率 |
| `bureau_covered_cnt` | `BIGINT` | NO | `0 <= bureau_covered_cnt <= apply_cnt` | METRIC-008 分母审计列（有征信覆盖客户数） |
| `due_instalment_cnt` | `BIGINT` | NO | `>= 0` | METRIC-009/010 分母审计列（到期分期期数） |
| `prev_app_cnt` | `BIGINT` | NO | `>= 0` | METRIC-011 分母审计列（去重历史申请笔数） |
| `as_of_ts` | `TIMESTAMPTZ` | NO | 无默认值（由发布事务写入真实时间） | 数据发布时间戳（新鲜度与 stale 判定依据） |

### 6.2 表二：`risk_mart.dws_risk_segment_d`（DWS 客群分群风险日汇总）

- **中文说明**：按单一受控业务维度切分的客群风险日汇总，供分群对比与筛选。一次查询只选一个 `segment_type`。
- **粒度与主键**：复合主键 `(stat_date, segment_type, segment_value)`。
- **指标支持**：支持 `METRIC-001` ~ `METRIC-011`；**不支持 `METRIC-012`**（该列不存在于本表，链路对账差异无客群归属语义）。
- **分群维度白名单（`segment_type` 只允许以下 4 值）**：
  - `AGE_BAND`：由 `-DAYS_BIRTH / 365.25` 折算年龄后分箱 `<25`、`25-34`、`35-44`、`45-54`、`55+`；超出 18–100 岁的异常值进入隔离审计而不入组。
  - `INCOME_BAND`：按原始月收入 `AMT_INCOME_TOTAL` 固定区间 `<100000`、`100000-149999`、`150000-199999`、`200000-299999`、`>=300000`（缺失收入单列 `Unknown` 需同样满足 `apply_cnt>=50` 才发布，否则合并抑制）。
  - `EDUCATION`：`NAME_EDUCATION_TYPE` 受控枚举（`Academic degree`、`Higher education`、`Secondary / secondary special`、`Incomplete higher`、`Lower secondary`）；不在清单内的清洗异常值归 `Other` 并须满足最小样本量。
  - `REGION_RATING`：`REGION_RATING_CLIENT` 转字符串 `1`、`2`、`3`；其他异常编码归入审计不入白名单分群。
- **隐私保护**：不提供年龄段×收入段×教育等交叉组合分群，只保留单维聚合；所有行强制 `apply_cnt >= 50`。

| 列名 | PostgreSQL 类型 | 可空 | 默认值/约束 | 业务含义与对应指标 |
| --- | --- | --- | --- | --- |
| `stat_date` | `DATE` | NO | 复合 PK 第 1 列 | 观察快照业务日期 |
| `segment_type` | `VARCHAR(32)` | NO | 复合 PK 第 2 列；CHECK ∈ (`AGE_BAND`, `INCOME_BAND`, `EDUCATION`, `REGION_RATING`) | 分群维度编码 |
| `segment_value` | `VARCHAR(64)` | NO | 复合 PK 第 3 列 | 分群桶标签（非客户标识） |
| `data_origin` | `VARCHAR(64)` | NO | 同表 1 CHECK | 数据源标签 |
| `evidence_label` | `VARCHAR(8)` | NO | `实测` 或 `模拟`，与 `data_origin` 一致 | 实测/模拟标签 |
| `apply_cnt` | `BIGINT` | NO | **`>= 50`（k-匿名最小样本抑制 CHECK）** | METRIC-001 该分群申请客户数 |
| `default_cnt` | `BIGINT` | NO | `BETWEEN 0 AND apply_cnt` | METRIC-002 该分群目标违约客户数 |
| `default_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-003 该分群目标违约率 |
| `avg_credit_amt` | `NUMERIC(20,4)` | NO | `>= 0` | METRIC-004 该分群户均授信额度 |
| `cash_loan_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-005 该分群现金贷合同占比 |
| `annuity_income_ratio` | `NUMERIC(16,8)` | YES | `>= 0` | METRIC-006 该分群年金收入负担比 |
| `bureau_active_per_client` | `NUMERIC(12,6)` | NO | `>= 0` | METRIC-007 该分群户均征信在贷账户数 |
| `bureau_overdue_client_rate` | `NUMERIC(12,8)` | YES | `BETWEEN 0 AND 1` | METRIC-008 该分群有征信覆盖者当前逾期占比 |
| `instalment_dpd_pos_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-009 该分群到期分期逾期期数占比 |
| `instalment_dpd30_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-010 该分群到期分期 M1+ 占比 |
| `prev_refuse_rate` | `NUMERIC(12,8)` | NO | `BETWEEN 0 AND 1` | METRIC-011 该分群历史申请拒绝率 |
| `bureau_covered_cnt` | `BIGINT` | NO | `BETWEEN 0 AND apply_cnt` | METRIC-008 分母审计列 |
| `due_instalment_cnt` | `BIGINT` | NO | `>= 0` | METRIC-009/010 分母审计列 |
| `prev_app_cnt` | `BIGINT` | NO | `>= 0` | METRIC-011 分母审计列 |
| `as_of_ts` | `TIMESTAMPTZ` | NO | — | 发布时间戳 |

### 6.3 表三：`risk_mart.ads_recon_check_d`（ADS 跨源链路监管对账日明细）

- **中文说明**：记录各数据流转链路、各对账规则在指定 `stat_date` 的源/目标笔数与金额核对结果，服务监管对账视图与差异下钻（仅到链路/规则聚合层，不下钻到客户）。
- **粒度与主键**：复合主键 `(stat_date, source_system, recon_rule_code)`。
- **`source_system` 允许枚举**（此处表示链路环节名）：
  - `MSSQL_TO_RAW`：核心业务库抽取到 ODS 原始快照；
  - `RAW_TO_DWD`：ODS 快照到 DWD 清洗去重（按规则允许的去重剔除需在对账说明中解释，核心主表非重复场景差异应为 0）；
  - `DWD_TO_ADS`：DWD 客户主记录到 ADS 组合发布客户集合。
- **`recon_rule_code` 允许枚举**：`RECON-ROW-CNT`（核心笔数核对）、`RECON-AMT-CREDIT`（授信金额核对，用于金额差异展示，不与 `RECON-ROW-CNT` 混加进 `METRIC-012`）。T5 若增加规则，必须先更新本文档与本表 CHECK 白名单，不得任意写未登记编码。
- **指标支持**：支撑 `METRIC-012` 聚合计算与对账状态/差异查询（不直接冗余存 `recon_diff_rate` 列，避免跨行口径混乱）。

| 列名 | PostgreSQL 类型 | 可空 | 默认值/约束 | 业务含义 |
| --- | --- | --- | --- | --- |
| `stat_date` | `DATE` | NO | 复合 PK 第 1 列 | 对账观察快照日 |
| `source_system` | `VARCHAR(32)` | NO | 复合 PK 第 2 列；CHECK ∈ (`MSSQL_TO_RAW`, `RAW_TO_DWD`, `DWD_TO_ADS`) | 对账链路环节 |
| `recon_rule_code` | `VARCHAR(40)` | NO | 复合 PK 第 3 列；CHECK ∈ (`RECON-ROW-CNT`, `RECON-AMT-CREDIT`) | 对账规则编码 |
| `source_cnt` | `BIGINT` | NO | `>= 0` | 源端（或上游环节）记录笔数 |
| `target_cnt` | `BIGINT` | NO | `>= 0` | 目标端（或下游环节）记录笔数 |
| `cnt_diff` | `BIGINT` | NO | CHECK `cnt_diff = source_cnt - target_cnt` | 有符号笔数差（源 − 目标） |
| `source_amt` | `NUMERIC(38,2)` | NO | `>= 0` | 源端授信金额合计（行数核对行也填写同口径金额供审计） |
| `target_amt` | `NUMERIC(38,2)` | NO | `>= 0` | 目标端授信金额合计 |
| `amt_diff` | `NUMERIC(38,2)` | NO | CHECK `amt_diff = source_amt - target_amt`（分厘级 NUMERIC 精确计算） | 有符号金额差（源 − 目标） |
| `recon_status` | `VARCHAR(8)` | NO | CHECK ∈ (`PASS`, `WARN`, `FAIL`) | 对账结论：PASS 通过；WARN 阈值内提示；FAIL 超红线（P0 FAIL 阻断发布） |
| `data_origin` | `VARCHAR(64)` | NO | 同表 1 CHECK | 数据源标签 |
| `evidence_label` | `VARCHAR(8)` | NO | `实测` 或 `模拟`，与 `data_origin` 一致 | 实测/模拟标签 |
| `as_of_ts` | `TIMESTAMPTZ` | NO | — | 对账计算并落库时间戳 |

---

## 7. 参考 DDL（P0 建表基线契约）

以下 DDL 是 T4/T5 必须严格实现的字段契约基线（Staging 表采用同构列 + `run_id` 内部批次列，但 **Staging 表绝不进入 Text2SQL 白名单**）：

```sql
CREATE SCHEMA IF NOT EXISTS risk_mart;

CREATE TABLE IF NOT EXISTS risk_mart.ads_portfolio_risk_d (
    stat_date                    DATE PRIMARY KEY,
    data_origin                  VARCHAR(64) NOT NULL CHECK (data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label               VARCHAR(8) NOT NULL CHECK (evidence_label IN ('实测', '模拟')),
    apply_cnt                    BIGINT NOT NULL CHECK (apply_cnt >= 0),
    default_cnt                  BIGINT NOT NULL CHECK (default_cnt >= 0 AND default_cnt <= apply_cnt),
    default_rate                 NUMERIC(12,8) NOT NULL CHECK (default_rate BETWEEN 0 AND 1),
    avg_credit_amt               NUMERIC(20,4) NOT NULL CHECK (avg_credit_amt >= 0),
    cash_loan_rate               NUMERIC(12,8) NOT NULL CHECK (cash_loan_rate BETWEEN 0 AND 1),
    annuity_income_ratio         NUMERIC(16,8) CHECK (annuity_income_ratio >= 0),
    bureau_active_per_client     NUMERIC(12,6) NOT NULL CHECK (bureau_active_per_client >= 0),
    bureau_overdue_client_rate   NUMERIC(12,8) CHECK (bureau_overdue_client_rate BETWEEN 0 AND 1),
    instalment_dpd_pos_rate      NUMERIC(12,8) NOT NULL CHECK (instalment_dpd_pos_rate BETWEEN 0 AND 1),
    instalment_dpd30_rate        NUMERIC(12,8) NOT NULL CHECK (instalment_dpd30_rate BETWEEN 0 AND 1),
    prev_refuse_rate             NUMERIC(12,8) NOT NULL CHECK (prev_refuse_rate BETWEEN 0 AND 1),
    recon_diff_rate              NUMERIC(12,8) NOT NULL CHECK (recon_diff_rate BETWEEN 0 AND 1),
    bureau_covered_cnt           BIGINT NOT NULL CHECK (bureau_covered_cnt >= 0 AND bureau_covered_cnt <= apply_cnt),
    due_instalment_cnt           BIGINT NOT NULL CHECK (due_instalment_cnt >= 0),
    prev_app_cnt                 BIGINT NOT NULL CHECK (prev_app_cnt >= 0),
    as_of_ts                     TIMESTAMPTZ NOT NULL,
    CHECK ((data_origin = 'KAGGLE_HOME_CREDIT' AND evidence_label = '实测')
        OR (data_origin = 'SYNTHETIC_HOME_CREDIT_SEED42' AND evidence_label = '模拟'))
);

CREATE TABLE IF NOT EXISTS risk_mart.dws_risk_segment_d (
    stat_date                    DATE NOT NULL,
    segment_type                 VARCHAR(32) NOT NULL CHECK (segment_type IN ('AGE_BAND', 'INCOME_BAND', 'EDUCATION', 'REGION_RATING')),
    segment_value                VARCHAR(64) NOT NULL,
    data_origin                  VARCHAR(64) NOT NULL CHECK (data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label               VARCHAR(8) NOT NULL CHECK (evidence_label IN ('实测', '模拟')),
    apply_cnt                    BIGINT NOT NULL CHECK (apply_cnt >= 50),
    default_cnt                  BIGINT NOT NULL CHECK (default_cnt >= 0 AND default_cnt <= apply_cnt),
    default_rate                 NUMERIC(12,8) NOT NULL CHECK (default_rate BETWEEN 0 AND 1),
    avg_credit_amt               NUMERIC(20,4) NOT NULL CHECK (avg_credit_amt >= 0),
    cash_loan_rate               NUMERIC(12,8) NOT NULL CHECK (cash_loan_rate BETWEEN 0 AND 1),
    annuity_income_ratio         NUMERIC(16,8) CHECK (annuity_income_ratio >= 0),
    bureau_active_per_client     NUMERIC(12,6) NOT NULL CHECK (bureau_active_per_client >= 0),
    bureau_overdue_client_rate   NUMERIC(12,8) CHECK (bureau_overdue_client_rate BETWEEN 0 AND 1),
    instalment_dpd_pos_rate      NUMERIC(12,8) NOT NULL CHECK (instalment_dpd_pos_rate BETWEEN 0 AND 1),
    instalment_dpd30_rate        NUMERIC(12,8) NOT NULL CHECK (instalment_dpd30_rate BETWEEN 0 AND 1),
    prev_refuse_rate             NUMERIC(12,8) NOT NULL CHECK (prev_refuse_rate BETWEEN 0 AND 1),
    bureau_covered_cnt           BIGINT NOT NULL CHECK (bureau_covered_cnt >= 0 AND bureau_covered_cnt <= apply_cnt),
    due_instalment_cnt           BIGINT NOT NULL CHECK (due_instalment_cnt >= 0),
    prev_app_cnt                 BIGINT NOT NULL CHECK (prev_app_cnt >= 0),
    as_of_ts                     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (stat_date, segment_type, segment_value),
    CHECK ((data_origin = 'KAGGLE_HOME_CREDIT' AND evidence_label = '实测')
        OR (data_origin = 'SYNTHETIC_HOME_CREDIT_SEED42' AND evidence_label = '模拟'))
);

CREATE TABLE IF NOT EXISTS risk_mart.ads_recon_check_d (
    stat_date                    DATE NOT NULL,
    source_system                VARCHAR(32) NOT NULL CHECK (source_system IN ('MSSQL_TO_RAW', 'RAW_TO_DWD', 'DWD_TO_ADS')),
    recon_rule_code              VARCHAR(40) NOT NULL CHECK (recon_rule_code IN ('RECON-ROW-CNT', 'RECON-AMT-CREDIT')),
    source_cnt                   BIGINT NOT NULL CHECK (source_cnt >= 0),
    target_cnt                   BIGINT NOT NULL CHECK (target_cnt >= 0),
    cnt_diff                     BIGINT NOT NULL CHECK (cnt_diff = source_cnt - target_cnt),
    source_amt                   NUMERIC(38,2) NOT NULL CHECK (source_amt >= 0),
    target_amt                   NUMERIC(38,2) NOT NULL CHECK (target_amt >= 0),
    amt_diff                     NUMERIC(38,2) NOT NULL CHECK (amt_diff = source_amt - target_amt),
    recon_status                 VARCHAR(8) NOT NULL CHECK (recon_status IN ('PASS', 'WARN', 'FAIL')),
    data_origin                  VARCHAR(64) NOT NULL CHECK (data_origin IN ('KAGGLE_HOME_CREDIT', 'SYNTHETIC_HOME_CREDIT_SEED42')),
    evidence_label               VARCHAR(8) NOT NULL CHECK (evidence_label IN ('实测', '模拟')),
    as_of_ts                     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (stat_date, source_system, recon_rule_code),
    CHECK ((data_origin = 'KAGGLE_HOME_CREDIT' AND evidence_label = '实测')
        OR (data_origin = 'SYNTHETIC_HOME_CREDIT_SEED42' AND evidence_label = '模拟'))
);

-- 只读执行角色最小权限（由 T6 初始化密码，仅从 .env 读取）
-- CREATE ROLE risk_ro LOGIN PASSWORD :'risk_ro_password';
-- GRANT CONNECT ON DATABASE <db_name> TO risk_ro;  -- 由初始化脚本按环境变量代入，不在文档硬编码密码
-- GRANT USAGE ON SCHEMA risk_mart TO risk_ro;
-- GRANT SELECT ON risk_mart.ads_portfolio_risk_d,
--                 risk_mart.dws_risk_segment_d,
--                 risk_mart.ads_recon_check_d TO risk_ro;
-- REVOKE ALL ON ALL TABLES IN SCHEMA public FROM risk_ro;  -- 按实际 public 权限复核
-- ALTER ROLE risk_ro SET default_transaction_read_only = on;
-- ALTER ROLE risk_ro SET statement_timeout = '5s';
-- ALTER ROLE risk_ro SET lock_timeout = '2s';
-- ALTER ROLE risk_ro SET search_path = risk_mart, pg_catalog;
```

## 8. 安全查询示例（模拟数据占位，非实测结果）

以下 SQL 是模板生成器的合规范本（查询结果在 T0 不存在；运行结果取决于批次数据源标签）：

```sql
-- 示例 1：组合最新快照核心风险指标（命中 METRIC-001, METRIC-003, METRIC-010）
SELECT stat_date, apply_cnt, default_cnt, default_rate, instalment_dpd30_rate,
       data_origin, evidence_label, as_of_ts
FROM ads_portfolio_risk_d
WHERE stat_date = :stat_date
LIMIT 1;

-- 示例 2：年龄段违约率与户均授信对比（命中 METRIC-003, METRIC-004）
SELECT segment_value, apply_cnt, default_rate, avg_credit_amt,
       data_origin, evidence_label, as_of_ts
FROM dws_risk_segment_d
WHERE stat_date = :stat_date
  AND segment_type = 'AGE_BAND'
ORDER BY apply_cnt DESC
LIMIT 20;

-- 示例 3：各链路对账状态与差异（查询对账明细，不强行编造人群分群）
SELECT source_system, recon_rule_code, source_cnt, target_cnt, cnt_diff,
       source_amt, target_amt, amt_diff, recon_status,
       data_origin, evidence_label, as_of_ts
FROM ads_recon_check_d
WHERE stat_date = :stat_date
  AND recon_status = 'FAIL'
ORDER BY source_system, recon_rule_code
LIMIT 100;
```
