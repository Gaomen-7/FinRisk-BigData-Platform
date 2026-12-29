"""sqlglot AST guard for whitelist-only read-only SQL (GOV-SEC-004).

Every SQL string - deterministic template or optional LLM output - must pass
through this exact validator.  There is no "template exemption".
"""
from __future__ import annotations

import unicodedata
from dataclasses import dataclass, field
from typing import Any

import sqlglot
from sqlglot import exp

from .whitelist import (
    ALLOWED_REST_FUNCTIONS, DEFAULT_LIMIT, FORBIDDEN_FUNCTIONS, MAX_ROWS,
    MAX_SQL_CHARS, WHITELIST_COLUMNS, WHITELIST_SCHEMA, WHITELIST_TABLES,
)


@dataclass
class GuardResult:
    allowed: bool
    sql: str | None = None
    table: str | None = None
    guard_status: str = "ALLOWED"
    rejection_code: str | None = None
    message: str | None = None
    http_status: int = 200
    limit_value: int | None = None
    notes: list[str] = field(default_factory=list)
    failed_rule_ids: list[str] = field(default_factory=lambda: ["GOV-SEC-004"])

    def as_dict(self) -> dict[str, Any]:
        return {
            "allowed": self.allowed,
            "sql": self.sql,
            "table": self.table,
            "guard_status": self.guard_status,
            "rejection_code": self.rejection_code,
            "message": self.message,
            "http_status": self.http_status,
            "limit_value": self.limit_value,
            "notes": list(self.notes),
            "failed_rule_ids": list(self.failed_rule_ids),
        }


class SqlGuardError(Exception):
    def __init__(self, result: GuardResult) -> None:
        super().__init__(result.message or result.rejection_code or "SQL rejected")
        self.result = result


def _reject(code: str, message: str, *, http_status: int = 422,
            guard_status: str = "REJECTED_AST") -> GuardResult:
    return GuardResult(
        allowed=False, sql=None, guard_status=guard_status, rejection_code=code,
        message=message, http_status=http_status,
    )


def _has_control_or_hidden_chars(sql: str) -> str | None:
    for ch in sql:
        code = ord(ch)
        if ch in "\n\r\t":
            continue
        if code < 32 or code == 127:
            return "CONTROL_CHAR"
        if unicodedata.category(ch) == "Cf":  # zero-width / bidi format chars
            return "UNICODE_FORMAT_CHAR"
        if ch in ("\uff1b", "\u037e"):  # fullwidth / Greek question mark used as semicolon bypass
            return "ENCODED_SEMICOLON"
    if "%" in sql and any(p in sql.lower() for p in ("%73%65%6c", "%27", "%3b")):
        return "PERCENT_ENCODING_BYPASS"
    return None


def _normalize_table_name(name: str) -> str:
    return name.strip().strip('"').strip("`").lower()


def validate_sql(sql: Any) -> GuardResult:
    """Validate one SQL statement; never raises for untrusted input."""
    try:
        return _validate_sql_inner(sql)
    except Exception as exc:  # noqa: BLE001 - guard must fail closed, never 500
        return _reject("GUARD_INTERNAL_FAIL_CLOSED", f"SQL guard failed closed: {type(exc).__name__}")


def _validate_sql_inner(sql: Any) -> GuardResult:
    if not isinstance(sql, str):
        return _reject("PARSE_ERROR", "SQL must be a string")
    raw = sql.strip()
    if not raw:
        return _reject("PARSE_ERROR", "empty SQL")
    if len(raw) > MAX_SQL_CHARS:
        return _reject("SQL_TOO_LONG", f"SQL length exceeds {MAX_SQL_CHARS} chars")
    bad_char = _has_control_or_hidden_chars(raw)
    if bad_char:
        return _reject(bad_char, f"forbidden character/encoding pattern: {bad_char}")

    # Comments are never needed by whitelist templates and are a common bypass.
    if "--" in raw or "/*" in raw or "*/" in raw:
        return _reject("COMMENT_BYPASS", "SQL comments are not allowed",
                       http_status=403, guard_status="REJECTED_POLICY")

    # Allow one optional trailing semicolon, reject any other semicolon.
    candidate = raw
    if candidate.endswith(";"):
        candidate = candidate[:-1].rstrip()
    if ";" in candidate:
        return _reject("MULTI_STATEMENT", "multiple SQL statements are not allowed")

    try:
        statements = sqlglot.parse(candidate, read="postgres")
    except Exception as exc:  # noqa: BLE001
        return _reject("PARSE_ERROR", f"sqlglot parse error: {type(exc).__name__}")
    statements = [s for s in statements if s is not None]
    if len(statements) != 1:
        return _reject("MULTI_STATEMENT", f"expected 1 statement, got {len(statements)}")
    ast = statements[0]
    if type(ast) is not exp.Select:
        return _reject("NOT_SELECT", f"root statement must be SELECT, got {type(ast).__name__}",
                       http_status=403, guard_status="REJECTED_POLICY")
    if not ast.expressions:
        return _reject("EMPTY_SELECT_LIST", "SELECT projection list must not be empty")

    # Forbidden node classes: no CTE, joins, subqueries, set ops, DML/DDL,
    # transactions, locks, INTO, placeholders, windows, pivots.
    forbidden_classes: list[type] = [
        exp.With, exp.CTE, exp.Subquery, exp.Join, exp.Union, exp.Intersect,
        exp.Except, exp.Intersect, exp.Into, exp.Create, exp.Insert, exp.Update,
        exp.Delete, exp.Drop, exp.Alter, exp.Grant, exp.Revoke, exp.Copy,
        exp.Transaction, exp.Commit, exp.Rollback, exp.Set, exp.Use, exp.Command,
        exp.Merge, exp.Placeholder, exp.Parameter, exp.Window, exp.Pivot,
        exp.Lateral, exp.TableAlias,  # no alias shadowing/CTE aliases needed
    ]
    for cls_name in ("TruncateTable", "Execute", "Fetch", "Declare", "Analyze", "Explain"):
        cls = getattr(exp, cls_name, None)
        if cls is not None:
            forbidden_classes.append(cls)

    for node in ast.walk():
        node_type = type(node)
        if node_type is exp.Select and node is not ast:
            return _reject("SUBQUERY_NOT_ALLOWED", "nested SELECT/subquery is not allowed",
                           http_status=403, guard_status="REJECTED_POLICY")
        if isinstance(node, tuple(forbidden_classes)):
            if isinstance(node, exp.Union):
                code = "UNION_NOT_ALLOWED"
            elif isinstance(node, (exp.With, exp.CTE)):
                code = "CTE_NOT_ALLOWED"
            elif isinstance(node, exp.Join):
                code = "JOIN_NOT_ALLOWED"
            elif isinstance(node, exp.Subquery):
                code = "SUBQUERY_NOT_ALLOWED"
            elif isinstance(node, (exp.Placeholder, exp.Parameter)):
                code = "PLACEHOLDER_NOT_ALLOWED"
            elif isinstance(node, exp.TableAlias):
                code = "TABLE_ALIAS_NOT_ALLOWED"
            elif isinstance(node, (exp.Into, exp.Create, exp.Insert, exp.Update, exp.Delete,
                                   exp.Drop, exp.Alter, exp.Grant, exp.Revoke, exp.Copy,
                                   exp.Merge, exp.Transaction, exp.Commit, exp.Rollback,
                                   exp.Set, exp.Use, exp.Command)):
                code = "DDL_OR_DML_NOT_ALLOWED"
            else:
                code = "FORBIDDEN_AST_NODE"
            return _reject(code, f"forbidden SQL construct: {node_type.__name__}",
                           http_status=403, guard_status="REJECTED_POLICY")

    if ast.args.get("locks"):
        return _reject("TRANSACTION_OR_LOCK_NOT_ALLOWED", "row locks (FOR UPDATE/SHARE) are not allowed",
                       http_status=403, guard_status="REJECTED_POLICY")
    if ast.args.get("offset") is not None:
        return _reject("OFFSET_NOT_ALLOWED", "OFFSET pagination is not allowed")

    # Exactly one whitelist table in FROM.
    tables = list(ast.find_all(exp.Table))
    if len(tables) != 1:
        return _reject("TABLE_NOT_WHITELISTED", f"expected exactly 1 table, got {len(tables)}",
                       http_status=403, guard_status="REJECTED_POLICY")
    table_node = tables[0]
    if getattr(table_node, "catalog", ""):
        return _reject("SCHEMA_NOT_WHITELISTED", "cross-database table reference is not allowed",
                       http_status=403, guard_status="REJECTED_POLICY")
    schema = (table_node.db or "").strip().strip('"').strip("`").lower()
    table_name = _normalize_table_name(table_node.name)
    if schema and schema != WHITELIST_SCHEMA:
        return _reject("SCHEMA_NOT_WHITELISTED", f"schema '{schema}' is not whitelisted",
                       http_status=403, guard_status="REJECTED_POLICY")
    if table_name not in WHITELIST_TABLES:
        return _reject("TABLE_NOT_WHITELISTED", f"table '{table_name}' is not in the 3-table whitelist",
                       http_status=403, guard_status="REJECTED_POLICY")

    # SELECT * is forbidden; COUNT(*) is the only allowed Star.
    for star in ast.find_all(exp.Star):
        if not isinstance(star.parent, exp.Count):
            return _reject("SELECT_STAR_NOT_ALLOWED", "SELECT * is not allowed (COUNT(*) excepted)",
                           http_status=422, guard_status="REJECTED_AST")

    # Columns must exist in the table dictionary.
    allowed_cols = set(WHITELIST_COLUMNS[table_name])
    table_aliases = {table_name}
    for col in ast.find_all(exp.Column):
        col_name = _normalize_table_name(col.name)
        col_schema = (col.db or "").strip().strip('"').strip("`").lower()
        col_table = (col.table or "").strip().strip('"').strip("`").lower()
        if col_schema and col_schema != WHITELIST_SCHEMA:
            return _reject("SCHEMA_NOT_WHITELISTED", f"column schema '{col_schema}' is not whitelisted",
                           http_status=403, guard_status="REJECTED_POLICY")
        if col_table and col_table not in table_aliases:
            return _reject("COLUMN_NOT_WHITELISTED",
                           f"column qualifier '{col_table}' does not match the single whitelist table",
                           http_status=403, guard_status="REJECTED_POLICY")
        if col_name == "*" or col_name not in allowed_cols:
            return _reject("COLUMN_NOT_WHITELISTED",
                           f"column '{col.table + '.' if col.table else ''}{col_name}' is not in {table_name} dictionary",
                           http_status=403, guard_status="REJECTED_POLICY")

    # Functions: strict allowlist, no unknown UDFs or dangerous builtins.
    # sqlglot models boolean/comparison operators (AND/OR/NOT/=/>/IN/BETWEEN)
    # as Func subclasses too; those are expression operators, not SQL functions.
    for func in ast.find_all(exp.Func):
        if isinstance(func, (exp.Binary, exp.Unary, exp.Connector, exp.Predicate)):
            continue
        if isinstance(func, exp.Anonymous):
            fname = (func.name or "").strip().lower()
        else:
            try:
                fname = (func.sql_name() or "").strip().lower()
            except Exception:  # noqa: BLE001
                fname = type(func).__name__.lower()
        if not fname:
            fname = type(func).__name__.lower()
        if fname in FORBIDDEN_FUNCTIONS or fname.startswith(("pg_", "dblink", "lo_", "xp_")):
            return _reject("FORBIDDEN_FUNCTION", f"dangerous function '{fname}' is forbidden",
                           http_status=403, guard_status="REJECTED_POLICY")
        if fname not in ALLOWED_REST_FUNCTIONS:
            return _reject("UNKNOWN_FUNCTION", f"function '{fname}' is not in the allowed read-only function set",
                           http_status=403, guard_status="REJECTED_POLICY")

    # Enforce LIMIT <= 500.
    notes: list[str] = []
    limit_node = ast.args.get("limit")
    limit_value: int
    if limit_node is None:
        limit_value = DEFAULT_LIMIT
        ast.set("limit", exp.Limit(expression=exp.Literal.number(limit_value)))
        notes.append(f"LIMIT_ADDED_{limit_value}")
    else:
        if limit_node.args.get("offset") is not None or ast.args.get("offset") is not None:
            return _reject("OFFSET_NOT_ALLOWED", "OFFSET pagination is not allowed")
        limit_expr = limit_node.expression
        if limit_expr is None:
            return _reject("LIMIT_INVALID", "LIMIT ALL / empty LIMIT is not allowed")
        if not isinstance(limit_expr, exp.Literal) or not limit_expr.is_int:
            return _reject("LIMIT_INVALID", "LIMIT must be an integer literal")
        try:
            limit_value = int(limit_expr.this)
        except Exception:  # noqa: BLE001
            return _reject("LIMIT_INVALID", "LIMIT must be an integer literal")
        if limit_value < 0:
            return _reject("LIMIT_INVALID", "negative LIMIT is not allowed")
        if limit_value > MAX_ROWS:
            # GOV-SEC-004 lists over-limit LIMIT as an attack sample that must be rejected.
            return _reject("LIMIT_EXCEEDS_MAX", f"LIMIT {limit_value} exceeds hard cap {MAX_ROWS}",
                           http_status=422, guard_status="REJECTED_AST")
        notes.append(f"LIMIT_OK_{limit_value}")

    final_sql = ast.sql(dialect="postgres")
    # Defense in depth: re-parse final SQL and make sure nothing changed structurally.
    reparsed = sqlglot.parse(final_sql, read="postgres")
    if len(reparsed) != 1 or type(reparsed[0]) is not exp.Select:
        return _reject("GUARD_INTERNAL_FAIL_CLOSED", "rendered SQL failed re-parse check")

    return GuardResult(
        allowed=True,
        sql=final_sql,
        table=f"{WHITELIST_SCHEMA}.{table_name}",
        guard_status="ALLOWED",
        limit_value=limit_value,
        notes=notes,
    )


def enforce_sql(sql: Any) -> GuardResult:
    result = validate_sql(sql)
    if not result.allowed:
        raise SqlGuardError(result)
    return result