#!/usr/bin/env python3
"""FinRisk-BigData-Platform | T2 deterministic Home Credit generator (seed=42).

Generates strictly schema-aligned synthetic Home Credit four tables plus Mongo
channel/event JSONL when no verifiable local Kaggle CSV exists.

- data_origin = SYNTHETIC_HOME_CREDIT_SEED42, evidence_label = 模拟
- deterministic: same seed + same parameters => identical per-table content SHA-256
- default scale: 100,000 applications + associated bureau / previous_application /
  installments_payments details (>= requirement "至少 10 万条主申请及关联明细")
- fault/drill samples are NEVER written into the main output dir; only to the
  explicit --drill-sandbox directory labelled DRILL_FAULT_SAMPLE.

Log first line and last line both print data_origin + evidence_label.
"""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import sys
import time
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from home_credit_common import (  # noqa: E402
    SCHEMA_PATH,
    TABLE_ORDER,
    SplitMix64,
    canonical_json,
    cents_str,
    column_names,
    load_schema,
    schema_hash,
    sha256_file,
    sha256_lines,
)

DATA_ORIGIN = "SYNTHETIC_HOME_CREDIT_SEED42"
EVIDENCE_LABEL = "模拟"
ANCHOR = dt.datetime(2026, 12, 28, tzinfo=dt.timezone.utc)

WEEKDAYS = ["MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY"]
ORGS = [
    "Business Entity Type 3", "School", "Government", "XNA", "Other", "Religion",
    "Electricity", "Laborers", "Business Entity Type 2", "Self-employed",
    "Medicine", "Business Entity Type 1", "Police", "Postal", "Trade: type 7",
    "Construction", "Housing", "Military", "Security", "University",
]
BUILDING_COLS = [
    f"{p}_{s}" for p in ["APARTMENTS", "BASEMENTAREA", "YEARS_BEGINEXPLUATATION", "YEARS_BUILD",
                         "COMMONAREA", "ELEVATORS", "ENTRANCES", "FLOORSMAX", "FLOORSMIN", "LANDAREA",
                         "LIVINGAPARTMENTS", "LIVINGAREA", "NONLIVINGAPARTMENTS", "NONLIVINGAREA"]
    for s in ["AVG", "MODE", "MEDI"]
] + ["TOTALAREA_MODE"]
OCCUPATIONS = ["Laborers", "Core staff", "Managers", "Drivers", "Sales staff", "High skill tech staff",
               "Accountants", "Medicine staff", "Security staff", "Cooking staff", "Cleaning staff",
               "Private service staff", "Low-skill Laborers", "Waiters/barmen staff", "Secretaries"]
PREV_GOODS = ["Mobile", "Consumer electronics", "Furniture", "Audio/Video", "Computer", "Clothing and Accessories",
              "Construction materials", "House Construction", "Jewelry", "Medical supplies", "Auto", "XNA"]
CHANNELS = ["Credit and cash offices", "Country-wide", "Stone", "Regional / Local", "Internet", "Mobile"]
SELLER_INDUSTRY = ["Connectivity", "Consumer electronics", "Construction", "Furniture", "Industry", "Insurance",
                   "Jewelry", "MLM partners", "Tourism", "Auto technology"]

MSSQL_SCHEMA = "core"


def fmt_amount(cents: int) -> str:
    return cents_str(cents)


def fmt_float(val: float, digits: int) -> str:
    return f"{val:.{digits}f}"


def write_csv_table(out_dir: Path, table: str, schema: dict, rows_iterable):
    cols = column_names(schema, table)
    path = out_dir / schema["tables"][table]["csv_filename"]
    amount_fields = schema["tables"][table].get("amount_fields", [])
    sums = {f: Decimal("0.00") for f in amount_fields}
    content_lines: list[str] = []
    row_count = 0
    with open(path, "w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(cols)
        for row in rows_iterable:
            missing = [c for c in cols if c not in row]
            if missing:
                raise AssertionError(f"{table} row missing columns: {missing[:5]}")
            extra = [k for k in row if k not in cols]
            if extra:
                raise AssertionError(f"{table} row has extra columns: {extra[:5]}")
            vals = ["" if row[c] is None else str(row[c]) for c in cols]
            buf = io.StringIO()
            csv.writer(buf, lineterminator="").writerow(vals)
            content_lines.append(buf.getvalue())
            writer.writerow(vals)
            for f in amount_fields:
                if row[f] not in (None, ""):
                    sums[f] += Decimal(str(row[f]))
            row_count += 1
    stats = {
        "file": path.name,
        "rows": row_count,
        "bytes": path.stat().st_size,
        "file_sha256": sha256_file(path),
        "content_sha256": sha256_lines(content_lines),
        "amount_sums": {k: f"{v.quantize(Decimal('0.01')):.2f}" for k, v in sums.items()},
    }
    return stats


def generate_application(n: int, seed: int, schema: dict):
    rng = SplitMix64(seed).derive("application", seed)
    col_rngs = {c: SplitMix64(seed).derive(f"application:{c}", seed) for c in BUILDING_COLS}
    cols = column_names(schema, "application")
    clients: list[dict] = []
    for i in range(n):
        sk = 100001 + i
        contract = rng.weighted(["Cash loans", "Revolving loans"], [88, 12])
        own_car = rng.weighted(["Y", "N"], [34, 66])
        own_realty = rng.weighted(["Y", "N"], [69, 31])
        # log-uniform income between ~25,650 and ~4,000,000 (cents precision to 50 units)
        income_val = 10 ** (4.41 + rng.random() * 2.6)
        income_cents = max(25650 * 100, int(round(income_val / 50.0)) * 5000)
        credit_cents = max(50000 * 100, int(income_cents * (1.2 + rng.random() * 5.8)))
        credit_cents = int(round(credit_cents / 5000.0)) * 5000
        annuity_cents = None if rng.chance(0.008) else max(
            100 * 100, int(credit_cents * (0.035 + rng.random() * 0.055))
        )
        if contract == "Revolving loans" and rng.chance(0.25):
            goods_cents = None
        else:
            goods_cents = max(100 * 100, int(credit_cents * (0.75 + rng.random() * 0.25)))
        row = {
            "SK_ID_CURR": sk,
            "TARGET": 1 if rng.chance(0.085) else 0,
            "NAME_CONTRACT_TYPE": contract,
            "CODE_GENDER": rng.weighted(["F", "M", "XNA"], [58, 41, 1]),
            "FLAG_OWN_CAR": own_car,
            "FLAG_OWN_REALTY": own_realty,
            "CNT_CHILDREN": rng.weighted([0, 1, 2, 3, 4], [70, 20, 7, 2, 1]),
            "AMT_INCOME_TOTAL": fmt_amount(income_cents),
            "AMT_CREDIT": fmt_amount(credit_cents),
            "AMT_ANNUITY": "" if annuity_cents is None else fmt_amount(annuity_cents),
            "AMT_GOODS_PRICE": "" if goods_cents is None else fmt_amount(goods_cents),
            "NAME_TYPE_SUITE": None if rng.chance(0.004) else rng.weighted(
                ["Unaccompanied", "Family", "Spouse, partner", "Children", "Other_A", "Other_B", "Group of people"],
                [78, 12, 5, 1, 1, 2, 1]),
            "NAME_INCOME_TYPE": rng.weighted(
                ["Working", "Commercial associate", "State servant", "Pensioner", "Unemployed", "Student",
                 "Businessman", "Maternity leave"], [52, 23, 10, 10, 2, 1, 1, 1]),
            "NAME_EDUCATION_TYPE": rng.weighted(
                ["Secondary / secondary special", "Higher education", "Incomplete higher", "Lower secondary",
                 "Academic degree"], [710, 250, 30, 8, 2]),
            "NAME_FAMILY_STATUS": rng.weighted(
                ["Married", "Single / not married", "Civil marriage", "Separated", "Widow"], [64, 17, 10, 5, 4]),
            "NAME_HOUSING_TYPE": rng.weighted(
                ["House / apartment", "With parents", "Municipal apartment", "Rented apartment",
                 "Office apartment", "Co-op apartment"], [89, 5, 2, 2, 1, 1]),
            "REGION_POPULATION_RELATIVE": fmt_float(0.0002 + rng.random() * 0.07, 6),
            "DAYS_BIRTH": -rng.randint(6570, 36525),
            "DAYS_EMPLOYED": 365243 if rng.chance(0.18) else -rng.randint(1, 15000),
            "DAYS_REGISTRATION": f"{-rng.randint(0, 20000)}.0",
            "DAYS_ID_PUBLISH": -rng.randint(0, 5000),
            "OWN_CAR_AGE": f"{rng.randint(1, 40)}.0" if own_car == "Y" and rng.chance(0.8) else None,
            "FLAG_MOBIL": 1 if rng.chance(0.999) else 0,
            "FLAG_EMP_PHONE": 1 if rng.chance(0.20) else 0,
            "FLAG_WORK_PHONE": 1 if rng.chance(0.20) else 0,
            "FLAG_CONT_MOBILE": 1 if rng.chance(0.95) else 0,
            "FLAG_PHONE": 1 if rng.chance(0.28) else 0,
            "FLAG_EMAIL": 1 if rng.chance(0.06) else 0,
            "OCCUPATION_TYPE": None if rng.chance(0.32) else rng.choice(OCCUPATIONS),
            "CNT_FAM_MEMBERS": None if rng.chance(0.001) else f"{rng.randint(1, 7)}.0",
            "REGION_RATING_CLIENT": rng.weighted([1, 2, 3], [10, 75, 15]),
            "REGION_RATING_CLIENT_W_CITY": rng.weighted([1, 2, 3], [8, 75, 17]),
            "WEEKDAY_APPR_PROCESS_START": rng.choice(WEEKDAYS),
            "HOUR_APPR_PROCESS_START": rng.randint(6, 20),
            "REG_REGION_NOT_LIVE_REGION": 1 if rng.chance(0.15) else 0,
            "REG_REGION_NOT_WORK_REGION": 1 if rng.chance(0.15) else 0,
            "LIVE_REGION_NOT_WORK_REGION": 1 if rng.chance(0.15) else 0,
            "REG_CITY_NOT_LIVE_CITY": 1 if rng.chance(0.13) else 0,
            "REG_CITY_NOT_WORK_CITY": 1 if rng.chance(0.13) else 0,
            "LIVE_CITY_NOT_WORK_CITY": 1 if rng.chance(0.10) else 0,
            "ORGANIZATION_TYPE": rng.choice(ORGS),
            "EXT_SOURCE_1": None if rng.chance(0.35) else fmt_float(0.01 + rng.random() * 0.98, 6),
            "EXT_SOURCE_2": None if rng.chance(0.003) else fmt_float(0.01 + rng.random() * 0.98, 6),
            "EXT_SOURCE_3": None if rng.chance(0.18) else fmt_float(0.01 + rng.random() * 0.98, 6),
            "FONDKAPREMONT_MODE": None if rng.chance(0.45) else rng.choice(
                ["reg oper account", "reg oper org", "not specified", "org spec account"]),
            "HOUSETYPE_MODE": None if rng.chance(0.40) else rng.choice(
                ["block of flats", "terraced house", "specific housing"]),
            "WALLSMATERIAL_MODE": None if rng.chance(0.45) else rng.choice(
                ["Stone, brick", "Block", "Panel", "Mixed", "Wooden", "Others"]),
            "EMERGENCYSTATE_MODE": None if rng.chance(0.40) else rng.choice(["No", "Yes"]),
            "DAYS_LAST_PHONE_CHANGE": None if rng.chance(0.001) else f"{-rng.randint(0, 4000)}.0",
        }
        obs30 = None if rng.chance(0.01) else rng.randint(0, 12)
        def30 = None if obs30 is None else rng.randint(0, obs30)
        obs60 = None if rng.chance(0.01) else rng.randint(0, 12)
        def60 = None if obs60 is None else rng.randint(0, obs60)
        row.update({
            "OBS_30_CNT_SOCIAL_CIRCLE": "" if obs30 is None else f"{obs30}.0",
            "DEF_30_CNT_SOCIAL_CIRCLE": "" if def30 is None else f"{def30}.0",
            "OBS_60_CNT_SOCIAL_CIRCLE": "" if obs60 is None else f"{obs60}.0",
            "DEF_60_CNT_SOCIAL_CIRCLE": "" if def60 is None else f"{def60}.0",
            "FLAG_DOCUMENT_3": 1 if rng.chance(0.35) else 0,
        })
        for i_doc in range(2, 22):
            key = f"FLAG_DOCUMENT_{i_doc}"
            if key not in row:
                row[key] = 1 if rng.chance(0.02) else 0
        for w in ["HOUR", "DAY", "WEEK", "MON", "QRT", "YEAR"]:
            key = f"AMT_REQ_CREDIT_BUREAU_{w}"
            row[key] = None if rng.chance(0.13) else f"{rng.randint(0, 8)}.0"
        for c in BUILDING_COLS:
            cr = col_rngs[c]
            row[c] = None if cr.chance(0.45) else fmt_float(cr.random(), 4)
        for c in cols:
            if c not in row:
                raise AssertionError(f"application column not generated: {c}")
        clients.append({"SK_ID_CURR": sk, "income_cents": income_cents, "credit_cents": credit_cents,
                        "annuity_cents": annuity_cents})
        yield row


def generate_bureau(n: int, seed: int, clients: list[dict]):
    rng = SplitMix64(seed).derive("bureau", seed)
    seq = 0
    for cl in clients:
        nb = rng.weighted([0, 1, 2, 3, 4, 5], [2, 18, 32, 25, 15, 8])
        for _ in range(nb):
            seq += 1
            active = rng.weighted(["Active", "Closed", "Sold", "Bad debt"], [50, 45, 3, 2])
            days_credit = -rng.randint(30, 4000)
            overdue = rng.randint(1, 120) if rng.chance(0.06) else 0
            ctype = rng.weighted(
                ["Consumer credit", "Credit card", "Car loan", "Mortgage", "Microloan",
                 "Loan for business development", "Another type of loan", "Cash loan (non-earmarked)"],
                [45, 25, 8, 5, 6, 4, 4, 3])
            sum_cents = rng.randint(50000, 2000000) * 100 + rng.randint(0, 99)
            if active == "Closed":
                debt_cents = 0 if rng.chance(0.85) else int(sum_cents * rng.random() * 0.5)
            else:
                debt_cents = int(sum_cents * rng.random() * 0.9)
            limit_cents = None
            if ctype == "Credit card":
                limit_cents = int(sum_cents * (0.5 + rng.random()))
            max_overdue_cents = int(rng.randint(1000, 50000) * 100) if rng.chance(0.10) else 0
            overdue_cents = int(rng.randint(500, 20000) * 100) if overdue > 0 else 0
            enddate = None
            if active == "Active":
                enddate = f"{days_credit + rng.randint(30, 3000)}.0"
            elif rng.chance(0.7):
                enddate = f"{min(-1, days_credit + rng.randint(30, 3000))}.0"
            row = {
                "SK_ID_CURR": cl["SK_ID_CURR"],
                "SK_ID_BUREAU": 5000001 + seq,
                "CREDIT_ACTIVE": active,
                "CREDIT_CURRENCY": rng.weighted(["currency 1", "currency 2", "currency 3", "currency 4"],
                                                [97, 1, 1, 1]),
                "DAYS_CREDIT": days_credit,
                "CREDIT_DAY_OVERDUE": overdue,
                "DAYS_CREDIT_ENDDATE": enddate,
                "DAYS_ENDDATE_FACT": None if active == "Active" else f"{-rng.randint(1, 1500)}.0",
                "AMT_CREDIT_MAX_OVERDUE": fmt_amount(max_overdue_cents),
                "CNT_CREDIT_PROLONG": 1 if rng.chance(0.03) else 0,
                "AMT_CREDIT_SUM": fmt_amount(sum_cents),
                "AMT_CREDIT_SUM_DEBT": fmt_amount(debt_cents),
                "AMT_CREDIT_SUM_LIMIT": None if limit_cents is None else fmt_amount(limit_cents),
                "AMT_CREDIT_SUM_OVERDUE": fmt_amount(overdue_cents),
                "CREDIT_TYPE": ctype,
                "DAYS_CREDIT_UPDATE": min(0, days_credit + rng.randint(0, -days_credit)),
                "AMT_ANNUITY": None if rng.chance(0.25) else fmt_amount(rng.randint(1000, 30000) * 100),
            }
            yield row


def generate_previous(n: int, seed: int, clients: list[dict]):
    rng = SplitMix64(seed).derive("previous_application", seed)
    seq = 0
    prev_meta: list[dict] = []
    for cl in clients:
        npv = rng.weighted([0, 1, 2, 3, 4, 5], [8, 32, 33, 18, 7, 2])
        for _ in range(npv):
            seq += 1
            status = rng.weighted(["Approved", "Refused", "Canceled", "Unused offer"], [58, 20, 17, 5])
            contract = rng.weighted(["Cash loans", "Consumer loans", "Revolving loans"], [55, 35, 10])
            app_cents = rng.randint(50000, 3000000) * 100
            if status == "Approved":
                credit_cents = int(app_cents * (0.72 + rng.random() * 0.28))
                credit_cents = int(round(credit_cents / 100.0)) * 100
            elif rng.chance(0.5):
                credit_cents = 0
            else:
                credit_cents = int(app_cents * (0.5 + rng.random() * 0.5))
                credit_cents = int(round(credit_cents / 100.0)) * 100
            cnt_pay = rng.randint(3, 36)
            annuity_cents = None if rng.chance(0.05) else max(
                10000, int((max(credit_cents, 100000) / cnt_pay) * (1.05 + rng.random() * 0.25))
            )
            days_decision = -rng.randint(0, 2000)
            first_due = days_decision + rng.randint(15, 45)
            last_due = first_due - cnt_pay * 30
            first_drawing = 365243.0 if contract == "Revolving loans" and rng.chance(0.5) else float(
                days_decision - rng.randint(0, 30))
            row = {
                "SK_ID_PREV": 2000001 + seq,
                "SK_ID_CURR": cl["SK_ID_CURR"],
                "NAME_CONTRACT_TYPE": contract,
                "AMT_ANNUITY": None if annuity_cents is None else fmt_amount(annuity_cents),
                "AMT_APPLICATION": fmt_amount(app_cents),
                "AMT_CREDIT": fmt_amount(credit_cents),
                "AMT_DOWN_PAYMENT": None if rng.chance(0.35) else fmt_amount(
                    int(app_cents * rng.random() * 0.25)),
                "AMT_GOODS_PRICE": None if rng.chance(0.04) else fmt_amount(app_cents),
                "WEEKDAY_APPR_PROCESS_START": rng.choice(WEEKDAYS),
                "HOUR_APPR_PROCESS_START": rng.randint(8, 20),
                "FLAG_LAST_APPL_PER_CONTRACT": "Y",
                "NFLAG_LAST_APPL_IN_DAY": 1,
                "RATE_DOWN_PAYMENT": None if rng.chance(0.30) else fmt_float(rng.random() * 0.3, 6),
                "RATE_INTEREST_PRIMARY": None if rng.chance(0.60) else fmt_float(0.05 + rng.random() * 0.3, 6),
                "RATE_INTEREST_PRIVILEGED": None if rng.chance(0.70) else fmt_float(0.05 + rng.random() * 0.3, 6),
                "NAME_CASH_LOAN_PURPOSE": None if rng.chance(0.10) else rng.choice(
                    ["XAP", "Repairs", "Other", "Buying a home", "Buying a car", "Education",
                     "Wedding / gift / holiday", "Business development", "Buying a mobile phone",
                     "Car repairs", "Furniture", "Machinery", "Medicine", "Taxes"]),
                "NAME_CONTRACT_STATUS": status,
                "DAYS_DECISION": days_decision,
                "NAME_PAYMENT_TYPE": rng.weighted(
                    ["Cash through the bank", "None", "Non-cash from your account",
                     "Cashless from the account of the employer", "XNA"], [50, 20, 15, 10, 5]),
                "CODE_REJECT_REASON": rng.weighted(["XAP", "HC", "LIMIT", "SCO", "VERIFY", "DEP", "CLIENT"],
                                                   [55, 15, 8, 7, 5, 5, 5]),
                "NAME_TYPE_SUITE": None if rng.chance(0.02) else rng.weighted(
                    ["Unaccompanied", "Family", "Spouse, partner", "Children", "Group of people"], [90, 5, 3, 1, 1]),
                "NAME_CLIENT_TYPE": rng.weighted(["Repeater", "New", "Refreshed"], [60, 30, 10]),
                "NAME_GOODS_CATEGORY": None if rng.chance(0.15) else rng.choice(PREV_GOODS),
                "NAME_PORTFOLIO": rng.weighted(["POS", "Cash", "Cards", "XNA"], [45, 40, 10, 5]),
                "NAME_PRODUCT_TYPE": rng.weighted(["x-sell", "walk-in", "XNA"], [55, 35, 10]),
                "CHANNEL_TYPE": None if rng.chance(0.05) else rng.choice(CHANNELS),
                "SELLERPLACE_AREA": rng.randint(0, 150),
                "NAME_SELLER_INDUSTRY": None if rng.chance(0.05) else rng.choice(SELLER_INDUSTRY),
                "CNT_PAYMENT": None if rng.chance(0.02) else f"{cnt_pay}.0",
                "NAME_YIELD_GROUP": rng.weighted(["low_normal", "middle", "high", "XNA"], [50, 30, 15, 5]),
                "PRODUCT_COMBINATION": rng.choice(
                    ["POS household with interest", "Cash", "POS mobile with interest",
                     "POS industry with interest", "Card X-Sell", "POS others without interest"]),
                "DAYS_FIRST_DRAWING": f"{first_drawing:.1f}",
                "DAYS_FIRST_DUE": f"{first_due}.0",
                "DAYS_LAST_DUE_1ST_VERSION": f"{last_due}.0",
                "DAYS_LAST_DUE": f"{last_due - rng.randint(0, 10)}.0",
                "DAYS_TERMINATION": None if status in ("Refused", "Canceled") and rng.chance(0.4)
                else f"{last_due - rng.randint(0, 10)}.0",
                "NFLAG_INSURED_ON_APPROVAL": None if rng.chance(0.1) else f"{1 if rng.chance(0.2) else 0}.0",
            }
            prev_meta.append({
                "SK_ID_PREV": row["SK_ID_PREV"], "SK_ID_CURR": cl["SK_ID_CURR"],
                "status": status, "annuity_cents": annuity_cents, "credit_cents": credit_cents,
            })
            yield row
    generate_previous.meta = prev_meta  # type: ignore[attr-defined]


def generate_installments(seed: int, prev_meta: list[dict]):
    rng = SplitMix64(seed).derive("installments_payments", seed)
    for p in prev_meta:
        if p["status"] != "Approved":
            continue
        total = rng.randint(3, 12)
        future = rng.randint(0, min(2, total - 1)) if rng.chance(0.35) else 0
        due = total - future
        version = f"{1.0 if rng.chance(0.25) else 0.0}"
        base_amt = p["annuity_cents"] or max(10000, p["credit_cents"] // max(1, total) if p["credit_cents"] else 50000)
        for j in range(total):
            num = j + 1
            if j < due:
                days_inst = -(due - j) * 30 + rng.randint(0, 10)
                r = rng.random()
                if r < 0.03:
                    entry = None
                    payment = None
                elif r < 0.18:
                    entry = days_inst + rng.randint(1, 45)
                    base = max(100, int(base_amt * (0.70 + rng.random() * 0.32)))
                    payment = base
                else:
                    entry = days_inst - rng.randint(0, 5)
                    factor = 0.90 + rng.random() * 0.12
                    payment = max(100, int(base_amt * factor))
            else:
                days_inst = (j - due + 1) * 30 + rng.randint(1, 10)
                entry = None
                payment = None
            amount_instalment = max(100, int(base_amt * (0.98 + rng.random() * 0.04)))
            yield {
                "SK_ID_PREV": p["SK_ID_PREV"],
                "SK_ID_CURR": p["SK_ID_CURR"],
                "NUM_INSTALMENT_VERSION": version,
                "NUM_INSTALMENT_NUMBER": num,
                "DAYS_INSTALMENT": f"{days_inst}.0",
                "DAYS_ENTRY_PAYMENT": "" if entry is None else f"{entry}.0",
                "AMT_INSTALMENT": fmt_amount(amount_instalment),
                "AMT_PAYMENT": "" if payment is None else fmt_amount(payment),
            }


def generate_channel_events(out_dir: Path, n_apps: int, seed: int, batch_id: str):
    rng = SplitMix64(seed).derive("channel_events", seed)
    path = out_dir / "channel_events.jsonl"
    lines: list[str] = []
    seq = 0
    with open(path, "w", encoding="utf-8", newline="\n") as fh:
        for i in range(n_apps):
            sk = 100001 + i
            ne = rng.weighted([1, 2, 3], [25, 50, 25])
            for _ in range(ne):
                seq += 1
                offset = -rng.randint(0, 180)
                ts = ANCHOR - dt.timedelta(days=-offset, seconds=rng.randint(0, 86399))
                doc = {
                    "event_id": f"EVT-{batch_id}-{seq:08d}",
                    "SK_ID_CURR": sk,
                    "batch_id": batch_id,
                    "channel": rng.weighted(["APP", "WEB", "PARTNER", "BRANCH", "CALL_CENTER"], [45, 30, 10, 10, 5]),
                    "event_type": rng.weighted(
                        ["APPLICATION_STARTED", "DOC_UPLOAD", "PRE_APPROVAL", "APPLICATION_SUBMITTED"],
                        [25, 25, 20, 30]),
                    "status": rng.weighted(["SUCCESS", "PENDING", "ABANDONED"], [70, 20, 10]),
                    "event_day_offset": offset,
                    "event_ts": ts.isoformat(),
                    "device_type": rng.weighted(["ANDROID", "IOS", "WEB", "TABLET"], [45, 35, 15, 5]),
                    "prelim_score": round(rng.random(), 6),
                    "data_origin": DATA_ORIGIN,
                    "evidence_label": EVIDENCE_LABEL,
                }
                line = json.dumps(doc, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
                fh.write(line + "\n")
                lines.append(line)
    return {
        "file": path.name,
        "rows": seq,
        "bytes": path.stat().st_size,
        "file_sha256": sha256_file(path),
        "content_sha256": sha256_lines(lines),
    }


def write_drill_sandbox(sandbox_dir: Path, schema: dict, base_row: dict, seed: int):
    """Write deliberately dirty drill samples ONLY into the drill sandbox."""
    sandbox_dir.mkdir(parents=True, exist_ok=True)
    app_cols = column_names(schema, "application")
    bureau_cols = column_names(schema, "bureau")
    rng = SplitMix64(seed).derive("drill_sandbox", seed)

    def clone(base):
        return {c: base.get(c, "") for c in app_cols}

    base = clone(base_row)
    rows = []
    r1 = dict(base); r1["SK_ID_CURR"] = 900001; r1["TARGET"] = 1; rows.append(r1)
    r2 = dict(r1); rows.append(r2)  # duplicate SK_ID_CURR -> GOV-UNQ-001
    r3 = dict(base); r3["SK_ID_CURR"] = 900002; r3["AMT_CREDIT"] = "0.00"; r3["TARGET"] = 0; rows.append(r3)
    r4 = dict(base); r4["SK_ID_CURR"] = 900003; r4["TARGET"] = 2; rows.append(r4)
    r5 = dict(base); r5["SK_ID_CURR"] = 900004; r5["AMT_CREDIT"] = ""; rows.append(r5)
    r6 = dict(base); r6["SK_ID_CURR"] = 900005; r6["DAYS_BIRTH"] = -100; rows.append(r6)
    r7 = dict(base); r7["SK_ID_CURR"] = 900006; r7["DAYS_EMPLOYED"] = 365243; rows.append(r7)
    with open(sandbox_dir / "application_faults.csv", "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=app_cols, lineterminator="\n")
        w.writeheader(); w.writerows(rows)

    b1 = {c: (0 if "ID" in c and c != "SK_ID_CURR" else "") for c in bureau_cols}
    b1.update({"SK_ID_CURR": 999999, "SK_ID_BUREAU": 9900001, "CREDIT_ACTIVE": "Active",
               "CREDIT_CURRENCY": "currency 1", "DAYS_CREDIT": -100, "CREDIT_DAY_OVERDUE": 0,
               "DAYS_CREDIT_ENDDATE": None, "DAYS_ENDDATE_FACT": None, "AMT_CREDIT_MAX_OVERDUE": "0.00",
               "CNT_CREDIT_PROLONG": 0, "AMT_CREDIT_SUM": "1000.00", "AMT_CREDIT_SUM_DEBT": "0.00",
               "AMT_CREDIT_SUM_LIMIT": None, "AMT_CREDIT_SUM_OVERDUE": "0.00", "CREDIT_TYPE": "Consumer credit",
               "DAYS_CREDIT_UPDATE": -100, "AMT_ANNUITY": None})
    with open(sandbox_dir / "bureau_orphan_faults.csv", "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=bureau_cols, lineterminator="\n")
        w.writeheader(); w.writerow({k: ("" if v is None else v) for k, v in b1.items()})

    manifest = {
        "sandbox_only": True,
        "sandbox_dir": str(sandbox_dir),
        "data_origin": "DRILL_FAULT_SAMPLE",
        "evidence_label": EVIDENCE_LABEL,
        "note": "Fault-injection drill samples only; MUST NOT be loaded into MSSQL/Mongo/PG source batch",
        "fault_cases": [
            {"file": "application_faults.csv", "fault": "GOV-UNQ-001", "desc": "duplicate SK_ID_CURR 900001"},
            {"file": "application_faults.csv", "fault": "GOV-ACC-002", "desc": "AMT_CREDIT=0.00 (SK_ID_CURR 900002)"},
            {"file": "application_faults.csv", "fault": "GOV-ACC-001", "desc": "TARGET=2 out of domain (SK_ID_CURR 900003)"},
            {"file": "application_faults.csv", "fault": "GOV-COM-003", "desc": "AMT_CREDIT NULL (SK_ID_CURR 900004)"},
            {"file": "application_faults.csv", "fault": "GOV-ACC-003", "desc": "DAYS_BIRTH=-100 out of domain (SK_ID_CURR 900005)"},
            {"file": "application_faults.csv", "fault": "GOV-ACC-003", "desc": "DAYS_EMPLOYED=365243 sentinel (SK_ID_CURR 900006)"},
            {"file": "bureau_orphan_faults.csv", "fault": "GOV-CON-001", "desc": "orphan SK_ID_CURR 999999"},
        ],
    }
    (sandbox_dir / "drill_fault_manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return manifest


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate deterministic Home Credit seed=42 synthetic source data")
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--batch-id", default="T2-20261228-SEED42")
    parser.add_argument("--applications", type=int, default=100000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--schema", default=None)
    parser.add_argument("--drill-sandbox", default=None,
                        help="Separate sandbox directory for dirty fault-drill samples (never the main output dir)")
    args = parser.parse_args()

    schema = load_schema(args.schema)
    out_dir = Path(args.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    if args.drill_sandbox:
        sb = Path(args.drill_sandbox).resolve()
        if sb == out_dir.resolve() or out_dir.resolve() in sb.parents:
            raise SystemExit("drill sandbox must be OUTSIDE the main output dir")
    if args.applications < 1:
        raise SystemExit("--applications must be >= 1")

    t0 = time.time()
    print(f"[generate_home_credit] data_origin={DATA_ORIGIN} evidence_label={EVIDENCE_LABEL} "
          f"seed={args.seed} batch_id={args.batch_id} applications={args.applications} start", flush=True)

    base_row = next(generate_application(1, args.seed, schema))
    clients: list[dict] = []

    def app_stream():
        for i, row in enumerate(generate_application(args.applications, args.seed, schema)):
            if i == 0:
                base_row.update(row)
            yield row

    clients = [{"SK_ID_CURR": 100001 + i} for i in range(args.applications)]

    tables_stats = {}
    tables_stats["application"] = write_csv_table(out_dir, "application", schema, app_stream())

    # previous_application must be generated before installments (need FK metadata)
    prev_rows_holder = {}

    def prev_stream():
        gen = generate_previous(args.applications, args.seed, clients)
        for row in gen:
            yield row
        prev_rows_holder["meta"] = generate_previous.meta  # type: ignore[attr-defined]

    tables_stats["bureau"] = write_csv_table(out_dir, "bureau", schema,
                                             generate_bureau(args.applications, args.seed, clients))
    tables_stats["previous_application"] = write_csv_table(out_dir, "previous_application", schema, prev_stream())
    tables_stats["installments_payments"] = write_csv_table(
        out_dir, "installments_payments", schema, generate_installments(args.seed, prev_rows_holder["meta"]))
    events_stats = generate_channel_events(out_dir, args.applications, args.seed, args.batch_id)

    main_files = {t: tables_stats[t]["file_sha256"] for t in TABLE_ORDER}
    input_manifest_hash = hashlib.sha256(
        canonical_json({"tables": main_files, "channel_events": events_stats["file_sha256"]}).encode("utf-8")
    ).hexdigest()

    manifest = {
        "manifest_version": "generated_source_manifest.v1",
        "batch_id": args.batch_id,
        "seed": args.seed,
        "data_origin": DATA_ORIGIN,
        "evidence_label": EVIDENCE_LABEL,
        "schema_path": "governance/schemas/home_credit_schema.json",
        "schema_hash": schema_hash(schema),
        "generator": "scripts/generate_home_credit.py",
        "applications": args.applications,
        "tables": {t: tables_stats[t] for t in TABLE_ORDER},
        "channel_events": events_stats,
        "input_manifest_hash": input_manifest_hash,
        "elapsed_seconds": round(time.time() - t0, 3),
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
                                           encoding="utf-8")
    if args.drill_sandbox:
        write_drill_sandbox(Path(args.drill_sandbox), schema, base_row, args.seed)

    rows_total = sum(tables_stats[t]["rows"] for t in TABLE_ORDER) + events_stats["rows"]
    print(f"[generate_home_credit] manifest={out_dir / 'manifest.json'} rows_total={rows_total} "
          f"elapsed={round(time.time() - t0, 2)}s", flush=True)
    for t in TABLE_ORDER:
        s = tables_stats[t]
        print(f"  {t}: rows={s['rows']} content_sha256={s['content_sha256']} amount_sums={s['amount_sums']}",
              flush=True)
    print(f"  channel_events: rows={events_stats['rows']} content_sha256={events_stats['content_sha256']}", flush=True)
    print(f"[generate_home_credit] data_origin={DATA_ORIGIN} evidence_label={EVIDENCE_LABEL} done", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())