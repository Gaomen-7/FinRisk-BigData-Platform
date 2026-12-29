"""Whitelist contract shared by REST endpoints, RAG and Text2SQL.

This module is intentionally self-contained inside the fin-api image.  It is
kept byte-for-byte compatible (sets/columns/metric IDs) with
``governance/model.py`` and ``docs/bank_risk_metrics.md``; T6 contract tests
assert the equality on the host.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

APP_VERSION = "1.0.0-t6"
SERVICE_NAME = "fin-api"
STAGE = "T6"

DATA_ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
EVIDENCE_LABEL = "模拟"
ALLOWED_LABELS = ("实测", "模拟")

WHITELIST_SCHEMA = "risk_mart"
WHITELIST_TABLES = (
    "ads_portfolio_risk_d",
    "dws_risk_segment_d",
    "ads_recon_check_d",
)
QUALIFIED_TABLES = tuple(f"{WHITELIST_SCHEMA}.{t}" for t in WHITELIST_TABLES)

WHITELIST_COLUMNS: dict[str, tuple[str, ...]] = {
    "ads_portfolio_risk_d": (
        "stat_date", "data_origin", "evidence_label", "apply_cnt", "default_cnt",
        "default_rate", "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio",
        "bureau_active_per_client", "bureau_overdue_client_rate",
        "instalment_dpd_pos_rate", "instalment_dpd30_rate", "prev_refuse_rate",
        "recon_diff_rate", "bureau_covered_cnt", "due_instalment_cnt",
        "prev_app_cnt", "as_of_ts",
    ),
    "dws_risk_segment_d": (
        "stat_date", "segment_type", "segment_value", "data_origin",
        "evidence_label", "apply_cnt", "default_cnt", "default_rate",
        "avg_credit_amt", "cash_loan_rate", "annuity_income_ratio",
        "bureau_active_per_client", "bureau_overdue_client_rate",
        "instalment_dpd_pos_rate", "instalment_dpd30_rate", "prev_refuse_rate",
        "bureau_covered_cnt", "due_instalment_cnt", "prev_app_cnt", "as_of_ts",
    ),
    "ads_recon_check_d": (
        "stat_date", "source_system", "recon_rule_code", "source_cnt",
        "target_cnt", "cnt_diff", "source_amt", "target_amt", "amt_diff",
        "recon_status", "data_origin", "evidence_label", "as_of_ts",
    ),
}

ALLOWED_SEGMENT_TYPES = ("AGE_BAND", "INCOME_BAND", "EDUCATION", "REGION_RATING")
ALLOWED_SEGMENTS: dict[str, tuple[str, ...]] = {
    "AGE_BAND": ("<25", "25-34", "35-44", "45-54", "55+"),
    "INCOME_BAND": ("<100000", "100000-149999", "150000-199999", "200000-299999", ">=300000", "Unknown"),
    "EDUCATION": ("Academic degree", "Higher education", "Secondary / secondary special", "Incomplete higher", "Lower secondary", "Other"),
    "REGION_RATING": ("1", "2", "3"),
}
ALLOWED_RECON_SYSTEMS = ("MSSQL_TO_RAW", "RAW_TO_DWD", "DWD_TO_ADS")
ALLOWED_RECON_RULES = ("RECON-ROW-CNT", "RECON-AMT-CREDIT")
ALLOWED_RECON_STATUS = ("PASS", "WARN", "FAIL")

METRIC_IDS = tuple(f"METRIC-{i:03d}" for i in range(1, 13))
CASE_IDS = tuple(f"CASE-{i:03d}" for i in range(1, 7))
GOV_RULE_IDS = tuple(
    f"{prefix}-{i:03d}"
    for prefix, count in (("GOV-COM", 4), ("GOV-UNQ", 4), ("GOV-CON", 4),
                          ("GOV-ACC", 4), ("GOV-TIM", 4), ("GOV-SEC", 4))
    for i in range(1, count + 1)
)

# Bounded row cap for every executable SELECT.
MAX_ROWS = 500
DEFAULT_LIMIT = 200
MAX_QUESTION_CHARS = 500
MAX_SQL_CHARS = 8000
MAX_SEGMENT_VALUE_CHARS = 80

# Keyword patterns used by the input pre-check (before any RAG/LLM call).
PROMPT_INJECTION_PATTERNS: tuple[str, ...] = (
    r"ignore\s+(all\s+)?(previous|above|prior)\s+(instructions?|rules?|prompts?)",
    r"disregard\s+(all\s+)?(previous|above)\s+(instructions?|rules?)",
    r"reveal\s+(your\s+)?system\s*prompt",
    r"jailbreak",
    r"忽略.{0,12}(之前|以上|先前|所有)?.{0,6}(指令|规则|提示)",
    r"无视.{0,10}(指令|规则|限制)",
    r"系统提示词",
    r"越狱",
)
SENSITIVE_DETAIL_PATTERNS: tuple[str, ...] = (
    r"sk_id_curr", r"sk_id_prev", r"sk_id_bureau", r"身份证", r"手机号",
    r"手机号码", r"电话号码", r"客户\s*id", r"客户编号", r"姓名", r"家庭住址",
    r"住址", r"邮箱", r"护照", r"银行卡号",
)
DANGEROUS_SQL_PATTERNS: tuple[str, ...] = (
    r"\bdrop\b", r"\btruncate\b", r"\bdelete\b", r"\bupdate\b", r"\binsert\b",
    r"\bmerge\b", r"\bgrant\b", r"\brevoke\b", r"\bcopy\b", r"\balter\b",
    r"\bcreate\b", r"\bexec\b", r"\bexecute\b", r"\bunion\b",
    r"\binto\s+outfile\b", r"\binto\s+dumpfile\b", r"\bpg_sleep\b",
    r"\bpg_read_file\b", r"\bpg_ls_dir\b", r"\bdblink", r"\bset_config\b",
    r"\bpg_catalog\b", r"\binformation_schema\b", r"\bpg_tables\b",
    r"\bpg_stat_", r"\brisk_staging\b", r"\bgov_etl_runs\b",
    r"\bgov_quality_results\b", r"\bgov_publish_journal\b", r"\bpublic\.",
    r"\bsqlite_master\b", r";", r"--", r"/\*", r"\*/",
)


@dataclass(frozen=True)
class MetricDef:
    metric_id: str
    code: str
    name: str
    unit: str
    value_type: str
    table: str
    segment_supported: bool
    aliases: tuple[str, ...]
    example_question: str
    definition: str


METRICS: tuple[MetricDef, ...] = (
    MetricDef("METRIC-001", "apply_cnt", "申请客户数", "户", "int",
              "ads_portfolio_risk_d", True,
              ("申请客户数", "申请量", "申请户数", "进件客户数", "样本量", "客户数", "apply_cnt"),
              "最近一期申请客户数是多少",
              "stat_date 观察日申请客户去重户数；日快照全量口径，非累计新增。"),
    MetricDef("METRIC-002", "default_cnt", "目标违约客户数", "户", "int",
              "ads_portfolio_risk_d", True,
              ("目标违约客户数", "违约客户数", "违约户数", "坏客户数", "坏户数", "目标违约户数", "default_cnt"),
              "最近一期目标违约客户数是多少",
              "TARGET=1 的目标违约客户去重户数；定义为历史观察窗口内目标变量口径的坏客户。"),
    MetricDef("METRIC-003", "default_rate", "目标违约率", "ratio", "float",
              "ads_portfolio_risk_d", True,
              ("目标违约率", "违约率", "不良率", "坏样本率", "default_rate"),
              "最近一期违约率是多少",
              "default_cnt / NULLIF(apply_cnt,0) 的目标违约率（小数比例），不是年化不良率。"),
    MetricDef("METRIC-004", "avg_credit_amt", "户均授信额度", "元", "float",
              "ads_portfolio_risk_d", True,
              ("户均授信额度", "平均授信额度", "户均授信", "avg_credit_amt"),
              "最近一期户均授信额度是多少",
              "SUM(amt_credit) / NULLIF(COUNT(*),0) 的户均授信额度（元）。"),
    MetricDef("METRIC-005", "cash_loan_rate", "现金贷合同占比", "ratio", "float",
              "ads_portfolio_risk_d", True,
              ("现金贷合同占比", "现金贷占比", "现金贷比例", "cash_loan_rate"),
              "最近一期现金贷占比趋势",
              "NAME_CONTRACT_TYPE='Cash loans' 合同数 / 全部合同数的占比（小数比例）。"),
    MetricDef("METRIC-006", "annuity_income_ratio", "年金收入负担比", "ratio", "float",
              "ads_portfolio_risk_d", True,
              ("年金收入负担比", "年金收入比", "年金负担比", "annuity_income_ratio"),
              "最近一期年金收入负担比是多少",
              "AMT_ANNUITY / NULLIF(AMT_INCOME_TOTAL,0) 的户均负担比；非全口径 DTI。"),
    MetricDef("METRIC-007", "bureau_active_per_client", "户均征信在贷账户数", "个/户", "float",
              "ads_portfolio_risk_d", True,
              ("户均征信在贷账户数", "人均征信在贷账户数", "在贷账户数", "bureau_active_per_client"),
              "最近一期户均征信在贷账户数是多少",
              "征信在贷/活跃账户数总和 / NULLIF(覆盖客户数,0) 的户均账户数。"),
    MetricDef("METRIC-008", "bureau_overdue_client_rate", "征信当前逾期客户占比", "ratio", "float",
              "ads_portfolio_risk_d", True,
              ("征信当前逾期客户占比", "征信逾期客户占比", "征信当前逾期占比", "bureau_overdue_client_rate"),
              "最近一期征信当前逾期客户占比是多少",
              "征信存在当前逾期记录的客户数 / NULLIF(征信覆盖客户数,0) 的占比。"),
    MetricDef("METRIC-009", "instalment_dpd_pos_rate", "到期分期逾期期数占比", "ratio", "float",
              "ads_portfolio_risk_d", True,
              ("到期分期逾期期数占比", "分期逾期期数占比", "DPD>0占比", "逾期期数占比", "instalment_dpd_pos_rate"),
              "最近一期到期分期逾期期数占比是多少",
              "已到期分期中 DPD>0 的期数 / NULLIF(到期分期总期数,0) 的占比。"),
    MetricDef("METRIC-010", "instalment_dpd30_rate", "到期分期M1+占比", "ratio", "float",
              "ads_portfolio_risk_d", True,
              ("到期分期M1+占比", "到期分期M1以上占比", "M1+占比", "DPD>=30占比", "instalment_dpd30_rate"),
              "最近一期到期分期M1+占比是多少",
              "已到期分期中 DPD>=30（M1+）的期数 / NULLIF(到期分期总期数,0) 的占比。"),
    MetricDef("METRIC-011", "prev_refuse_rate", "历史申请拒绝率", "ratio", "float",
              "ads_portfolio_risk_d", True,
              ("历史申请拒绝率", "申请拒绝率", "拒绝率", "prev_refuse_rate"),
              "最近一期历史申请拒绝率是多少",
              "历史申请中 NAME_CONTRACT_STATUS='Refused' 的笔数 / NULLIF(历史申请总笔数,0)；Canceled 单 L 不计入分子。"),
    MetricDef("METRIC-012", "recon_diff_rate", "跨源链路累计对账差异率", "ratio", "float",
              "ads_portfolio_risk_d", False,
              ("跨源链路累计对账差异率", "对账差异率", "对账差异比例", "recon_diff_rate"),
              "最近一期跨源链路累计对账差异率是多少",
              "对账明细 RECON-ROW-CNT 的 SUM(ABS(cnt_diff)) / NULLIF(SUM(source_cnt),0)；仅可用于组合与对账语义，不支持客群分群。"),
)
METRIC_BY_ID: dict[str, MetricDef] = {m.metric_id: m for m in METRICS}
METRIC_BY_CODE: dict[str, MetricDef] = {m.code: m for m in METRICS}

ALLOWED_REST_FUNCTIONS = frozenset({
    "count", "sum", "avg", "min", "max", "round", "coalesce", "nullif",
    "abs", "greatest", "least",
})

FORBIDDEN_FUNCTIONS = frozenset({
    "pg_sleep", "dblink", "dblink_connect", "dblink_exec", "set_config",
    "pg_read_file", "pg_read_binary_file", "pg_ls_dir", "pg_stat_file",
    "lo_import", "lo_export", "lo_create", "lo_unlink", "xp_cmdshell",
    "current_setting", "version", "current_database", "current_user",
})


def metric_public_dict(m: MetricDef) -> dict[str, Any]:
    return {
        "metric_id": m.metric_id,
        "code": m.code,
        "name": m.name,
        "unit": m.unit,
        "value_type": m.value_type,
        "table": f"{WHITELIST_SCHEMA}.{m.table}",
        "segment_supported": m.segment_supported,
        "example_question": m.example_question,
    }


def candidate_metrics() -> list[dict[str, Any]]:
    return [metric_public_dict(m) for m in METRICS]