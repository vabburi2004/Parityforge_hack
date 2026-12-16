"""Tester agent (data side): 3-tier Parquet dataset generator derived from dataset profiles & business rules."""

from __future__ import annotations

import csv
import json
import random
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel, Field

from app.events import emit_event
from core.llm import CacheMissError, LLMError, complete
from core.schema import LineageGraph, SourceNode

DATASET_FILE_MAP: dict[str, Path] = {
    "dataset_1.transactions": Path("datasets/dataset-1/transactions.csv"),
    "dataset_1.customers": Path("datasets/dataset-1/customers.csv"),
    "dataset_1.merchants": Path("datasets/dataset-1/merchants.csv"),
    "dataset_1.devices": Path("datasets/dataset-1/devices.csv"),
    "dataset_1.cards": Path("datasets/dataset-1/cards.csv"),
    "dataset_2.transactions": Path("datasets/dataset-2/transactions.csv"),
    "dataset_2.customers": Path("datasets/dataset-2/customers.csv"),
    "dataset_3.Financial_Transactions": Path("datasets/dataset-3/Financial_Transactions.csv"),
}


class EdgeCaseSpec(BaseModel):
    """Validated edge-case specification linked to a pipeline step business rule."""

    case_id: str
    category: str
    target_step: str
    targeted_rule: str
    source_table: str
    mutations: dict[str, Any] = Field(default_factory=dict)


class _EdgeCaseProposalList(BaseModel):
    proposals: list[EdgeCaseSpec] = Field(default_factory=list)


def _arrow_type_for_col(col_type: str) -> pa.DataType:
    t = col_type.lower()
    if t in ("int", "i4", "integer", "smallint", "tinyint"):
        return pa.int64()
    if t in ("bigint", "i8"):
        return pa.int64()
    if t in ("double", "float", "r8", "r4", "decimal", "numeric"):
        return pa.float64()
    if t in ("bool", "boolean"):
        return pa.bool_()
    return pa.string()


def _cast_value(raw: str | Any, col_type: str) -> Any:
    if raw is None or raw == "":
        return None
    t = col_type.lower()
    if t in ("int", "i4", "i8", "bigint", "integer", "smallint", "tinyint"):
        try:
            return int(float(raw))
        except (TypeError, ValueError):
            return None
    if t in ("double", "float", "r8", "r4", "decimal", "numeric"):
        try:
            return float(raw)
        except (TypeError, ValueError):
            return None
    if t in ("bool", "boolean"):
        if isinstance(raw, bool):
            return raw
        return str(raw).strip().lower() in ("1", "true", "yes")
    return str(raw)


def _load_csv_rows(
    csv_path: Path,
    source: SourceNode,
    *,
    limit: int | None = None,
    seed: int = 42,
    sample_mode: str = "head",
    required_predicate: Any = None,
) -> list[dict[str, Any]]:
    """Read CSV rows projecting and casting columns defined in SourceNode."""
    col_types = {c.name: c.type for c in source.columns}
    target_cols = [c.name for c in source.columns]

    rows: list[dict[str, Any]] = []
    if sample_mode == "reservoir" and limit is not None:
        rng = random.Random(seed)
        required_rows: list[dict[str, Any]] = []
        reservoir: list[dict[str, Any]] = []
        seen = 0
        with csv_path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for raw in reader:
                rec = {col: _cast_value(raw.get(col), col_types[col]) for col in target_cols}
                if required_predicate is not None and required_predicate(rec) and len(required_rows) < 500:
                    required_rows.append(rec)
                    continue
                seen += 1
                if len(reservoir) < limit:
                    reservoir.append(rec)
                else:
                    j = rng.randint(0, seen - 1)
                    if j < limit:
                        reservoir[j] = rec
        rows = (required_rows + reservoir)[:limit]
        return rows

    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for idx, raw in enumerate(reader):
            if limit is not None and idx >= limit:
                break
            rows.append({col: _cast_value(raw.get(col), col_types[col]) for col in target_cols})
    return rows


def _profile_rows(rows: list[dict[str, Any]], source: SourceNode) -> dict[str, Any]:
    """Compute aggregate statistics only (never raw rows) for LLM prompting."""
    stats: dict[str, Any] = {"row_count": len(rows), "columns": {}}
    for col in source.columns:
        vals = [r.get(col.name) for r in rows]
        non_null = [v for v in vals if v is not None]
        null_rate = round((len(vals) - len(non_null)) / len(vals), 4) if vals else 0.0
        col_stat: dict[str, Any] = {"type": col.type, "null_rate": null_rate}
        if non_null and all(isinstance(v, (int, float)) for v in non_null):
            col_stat["min"] = min(non_null)
            col_stat["max"] = max(non_null)
        elif non_null:
            distinct = sorted({str(v) for v in non_null})
            col_stat["distinct_count"] = len(distinct)
            if len(distinct) <= 10:
                col_stat["categories"] = distinct
        stats["columns"][col.name] = col_stat
    return stats


def _validate_edge_proposal(spec: EdgeCaseSpec, graph: LineageGraph) -> EdgeCaseSpec | None:
    """Validate an LLM-proposed edge case against actual source schemas."""
    src_by_name = {s.name: s for s in graph.sources}
    src_by_table = {s.table: s for s in graph.sources}
    src = src_by_name.get(spec.source_table) or src_by_table.get(spec.source_table)
    if src is None:
        return None
    col_types = {c.name: c.type for c in src.columns}
    cleaned_mutations: dict[str, Any] = {}
    for col, val in spec.mutations.items():
        if col not in col_types:
            continue
        if val is None:
            cleaned_mutations[col] = None
        else:
            casted = _cast_value(val, col_types[col])
            cleaned_mutations[col] = casted
    if not cleaned_mutations and spec.mutations:
        return None
    return EdgeCaseSpec(
        case_id=spec.case_id,
        category=spec.category,
        target_step=spec.target_step,
        targeted_rule=spec.targeted_rule,
        source_table=src.name,
        mutations=cleaned_mutations,
    )


def propose_edge_cases_with_llm(
    graph: LineageGraph,
    profiles: dict[str, dict[str, Any]],
    *,
    llm_mode: str | None = None,
    cache_dir: str | Path = "cache",
) -> list[EdgeCaseSpec]:
    """Ask LLM (temperature=0, schema + stats + rules only) to propose edge cases."""
    system = (
        "You are a senior data quality engineer. Given ONLY table schemas, aggregate statistics, "
        "and transformation business rules (never raw data), propose edge-case test rows covering "
        "NULL join keys, boundary thresholds, zero denominators, rounding, and SCD2 transitions. "
        "Return strict JSON matching the schema."
    )
    user = json.dumps(
        {
            "pipeline_id": graph.pipeline_id,
            "sources": {
                s.name: {
                    "table": s.table,
                    "columns": [c.model_dump() for c in s.columns],
                    "stats": profiles.get(s.name, {}),
                }
                for s in graph.sources
            },
            "steps": [
                {"id": st.id, "type": st.type, "business_rule": st.business_rule}
                for st in graph.steps
            ],
        },
        sort_keys=True,
    )
    try:
        raw = complete(
            system,
            user,
            json_schema=_EdgeCaseProposalList,
            mode=llm_mode,
            cache_dir=cache_dir,
        )
        parsed = _EdgeCaseProposalList.model_validate_json(raw)
        validated: list[EdgeCaseSpec] = []
        for item in parsed.proposals:
            ok = _validate_edge_proposal(item, graph)
            if ok is not None:
                validated.append(ok)
        return validated
    except (CacheMissError, LLMError, ValueError):
        return []


def _write_parquet(rows: list[dict[str, Any]], source: SourceNode, out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fields = [pa.field(c.name, _arrow_type_for_col(c.type)) for c in source.columns]
    schema = pa.schema(fields)
    arrays = []
    for c in source.columns:
        col_vals = [r.get(c.name) for r in rows]
        arrays.append(pa.array(col_vals, type=_arrow_type_for_col(c.type), from_pandas=False))
    table = pa.Table.from_arrays(arrays, schema=schema)
    pq.write_table(table, out_path)


def _deterministic_edge_cases_for_pipeline(
    graph: LineageGraph,
    baseline_data: dict[str, list[dict[str, Any]]],
    seed: int = 42,
) -> tuple[dict[str, list[dict[str, Any]]], list[EdgeCaseSpec]]:
    """Build profile-derived + synthetic edge-case datasets targeting every pipeline rule."""
    rng = random.Random(seed)
    pid = graph.pipeline_id
    edge_data: dict[str, list[dict[str, Any]]] = {}
    specs: list[EdgeCaseSpec] = []

    if pid == "pipeline_a_fraud_enrichment":
        # Anchor slice of 40 real profile-matched rows + synthetic edge rows
        txns = [dict(r) for r in baseline_data["src_transactions"][:40]]
        cust_ids = {r["customer_id"] for r in txns}
        merch_ids = {r["merchant_id"] for r in txns}
        custs = [dict(r) for r in baseline_data["src_customers"] if r["customer_id"] in cust_ids]
        merchs = [dict(r) for r in baseline_data["src_merchants"] if r["merchant_id"] in merch_ids]
        devs = [dict(r) for r in baseline_data["src_devices"] if r["customer_id"] in cust_ids]

        # Ensure a controlled synthetic customer & merchant exist
        custs.append({
            "customer_id": "SYNTH_C01", "country": "USA", "city": "New York",
            "annual_income": 1200000, "credit_score": 780, "customer_since": "2025-01-01",
            "account_type": "Premium", "risk_level": "Low", "loan_status": None,
        })
        custs.append({
            "customer_id": "SYNTH_C02", "country": "India", "city": "Delhi",
            "annual_income": 500000, "credit_score": 640, "customer_since": "2024-06-15",
            "account_type": "Savings", "risk_level": "High", "loan_status": "Active",
        })
        merchs.append({
            "merchant_id": "SYNTH_M01", "merchant_name": "Synth_Merchant_1",
            "category": "Electronics", "country": "USA", "risk_score": 0.65, "fraud_history": "Yes",
        })
        # Duplicate devices for SYNTH_C01 (must aggregate to 1 row, no fan-out!)
        devs.extend([
            {"device_id": "SYNTH_D01", "customer_id": "SYNTH_C01", "rooted": "No", "trusted_device": "Yes"},
            {"device_id": "SYNTH_D02", "customer_id": "SYNTH_C01", "rooted": "Yes", "trusted_device": "No"},
        ])

        base_t = dict(txns[0])

        def _make_t(tid: str, **overrides: Any) -> dict[str, Any]:
            row = dict(base_t)
            row["transaction_id"] = tid
            row.update(overrides)
            return row

        synth_txns = [
            # 1. NULL join key customer_id & NULL average_spending_30d -> LEFT JOIN keeps row, NULLIF handles 0
            _make_t("SYNTH_A_01", customer_id=None, merchant_id="SYNTH_M01", transaction_type="Purchase",
                    amount=100.0, average_spending_30d=0.0, timestamp="2025-01-01 00:00:00",
                    IP_country="usa", international="No", failed_login_attempts=0, merchant_risk=0.1, fraud_probability=0.1),
            # 2. Duplicate device customer (SYNTH_C01) + NULL loan_status + .5 rounding boundary + date boundary (tenure=0)
            _make_t("SYNTH_A_02", customer_id="SYNTH_C01", merchant_id="SYNTH_M01", transaction_type="Purchase",
                    amount=100.20, average_spending_30d=50.0, timestamp="2025-01-01 00:00:00",
                    IP_country="usa", international="Yes", failed_login_attempts=1, merchant_risk=0.2, fraud_probability=0.2),
            # 3. Filter boundary: amount == 0.0 (must drop)
            _make_t("SYNTH_A_03", customer_id="SYNTH_C01", merchant_id="SYNTH_M01", transaction_type="Purchase",
                    amount=0.0, timestamp="2025-02-01 12:00:00"),
            # 4. Filter boundary: negative amount (must drop)
            _make_t("SYNTH_A_04", customer_id="SYNTH_C01", merchant_id="SYNTH_M01", transaction_type="Transfer",
                    amount=-25.5, timestamp="2025-02-01 12:00:00"),
            # 5. Filter boundary: timestamp just before 2025-01-01 (must drop)
            _make_t("SYNTH_A_05", customer_id="SYNTH_C01", merchant_id="SYNTH_M01", transaction_type="Purchase",
                    amount=50.0, timestamp="2024-12-31 23:59:59"),
            # 6. Conditional Split: Refund (must drop)
            _make_t("SYNTH_A_06", customer_id="SYNTH_C02", merchant_id="SYNTH_M01", transaction_type="Refund",
                    amount=250.0, timestamp="2025-03-10 10:00:00"),
            # 7. Thresholds: merchant_risk == 0.50 & failed_login_attempts == 3 -> ELEVATED, .5 rounding 10.005
            _make_t("SYNTH_A_07", customer_id="SYNTH_C02", merchant_id="SYNTH_M01", transaction_type="Transfer",
                    amount=10.005, average_spending_30d=10.005, timestamp="2025-03-10 10:00:00",
                    IP_country="Germany", international="No", failed_login_attempts=3, merchant_risk=0.50, fraud_probability=0.74),
            # 8. Threshold: fraud_probability == 0.75 -> CRITICAL, unmatched merchant_id -> INNER JOIN drops
            _make_t("SYNTH_A_08", customer_id="SYNTH_C02", merchant_id="MISSING_MERCH", transaction_type="Purchase",
                    amount=500.0, timestamp="2025-03-10 10:00:00", fraud_probability=0.75),
        ]
        txns.extend(synth_txns)
        edge_data = {
            "src_transactions": txns,
            "src_customers": custs,
            "src_merchants": merchs,
            "src_devices": devs,
        }
        specs = [
            EdgeCaseSpec(case_id="A_NULL_JOIN_AND_ZERO_DENOM", category="nulls_and_zero_div", target_step="derive_fraud_features",
                         targeted_rule="NULL customer_id LEFT JOIN + NULLIF(average_spending_30d, 0.0)", source_table="src_transactions",
                         mutations={"transaction_id": "SYNTH_A_01"}),
            EdgeCaseSpec(case_id="A_DUPLICATE_DEVICES_NO_FANOUT", category="duplicate_keys", target_step="agg_device_posture",
                         targeted_rule="Pre-aggregate devices per customer_id without fan-out", source_table="src_devices",
                         mutations={"customer_id": "SYNTH_C01"}),
            EdgeCaseSpec(case_id="A_FILTER_BOUNDARIES_NEG_AND_DATE", category="thresholds_negatives_dates", target_step="filter_valid_txns",
                         targeted_rule="transaction_type IN ('Purchase','Transfer'), amount > 0, timestamp >= 2025-01-01", source_table="src_transactions",
                         mutations={"amount": 0.0}),
            EdgeCaseSpec(case_id="A_HALF_ROUNDING_AND_RISK_TIER", category="rounding_and_thresholds", target_step="derive_fraud_features",
                         targeted_rule="ROUND(..., 2) half-rounding + fraud_probability/merchant_risk thresholds", source_table="src_transactions",
                         mutations={"amount": 100.20, "merchant_risk": 0.50}),
        ]

    elif pid == "pipeline_b_account_risk_scd2":
        # Anchor slice of 10 accounts from dataset-3 + deterministic SCD2 transition sequences
        seen_accts: set[str] = set()
        anchor: list[dict[str, Any]] = []
        for r in baseline_data["src_financial_txns"]:
            if len(seen_accts) < 8:
                seen_accts.add(r["Sender_Account_ID"])
            if r["Sender_Account_ID"] in seen_accts:
                anchor.append(dict(r))

        base_r = dict(anchor[0])

        def _make_b(tid: str, acct: str, ts: str, risk: float, ip_risk: float, bal: float, xreg: int, rapid: int) -> dict[str, Any]:
            row = dict(base_r)
            row.update({
                "Transaction_ID": tid,
                "Sender_Account_ID": acct,
                "Transaction_Timestamp": ts,
                "Sender_Account_Risk_Score": risk,
                "IP_Risk_Score": ip_risk,
                "Balance_After": bal,
                "Cross_Region_Flag": xreg,
                "Rapid_Transfer_Flag": rapid,
            })
            return row

        synth_b = [
            # 1. Brand new single-event account
            _make_b("SYNTH_B_01", "SYNTH_ACC_NEW", "2025-01-05 08:00:00", 10.0, 10.0, 5000.0, 0, 0),
            # 2. Unchanged consecutive states (3 rows -> must collapse to 1 SCD2 row!)
            _make_b("SYNTH_B_02", "SYNTH_ACC_UNCH", "2025-01-10 09:00:00", 15.0, 20.0, 12000.0, 0, 0),
            _make_b("SYNTH_B_03", "SYNTH_ACC_UNCH", "2025-01-11 09:00:00", 18.0, 25.0, 15000.0, 0, 0),
            _make_b("SYNTH_B_04", "SYNTH_ACC_UNCH", "2025-01-12 09:00:00", 24.9, 69.9, 99999.9, 1, 0),
            # 3. Changed + Reinserted state (LOW -> HIGH -> LOW => 3 versions, must NOT collapse v3 into v1!)
            _make_b("SYNTH_B_05", "SYNTH_ACC_REV", "2025-02-01 10:00:00", 10.0, 10.0, 5000.0, 0, 0),
            _make_b("SYNTH_B_06", "SYNTH_ACC_REV", "2025-02-02 10:00:00", 50.0, 10.0, 5000.0, 1, 1),
            _make_b("SYNTH_B_07", "SYNTH_ACC_REV", "2025-02-03 10:00:00", 10.0, 10.0, 5000.0, 0, 0),
            # 4. Exact timestamp tie + thresholds (risk=25.0 MEDIUM, ip_risk=70.0 HIGH, balance=100000.0 WHALE)
            _make_b("SYNTH_B_08", "SYNTH_ACC_TIE", "2025-03-01 12:00:00", 25.0, 10.0, 10000.0, 0, 0),
            _make_b("SYNTH_B_09", "SYNTH_ACC_TIE", "2025-03-01 12:00:00", 25.0, 70.0, 100000.0, 1, 1),
            # 5. NULL numeric measure row
            _make_b("SYNTH_B_10", "SYNTH_ACC_NULL", "2025-03-15 00:00:00", None, None, None, 0, 0),  # type: ignore[arg-type]
        ]
        edge_data = {"src_financial_txns": anchor + synth_b}
        specs = [
            EdgeCaseSpec(case_id="B_SCD2_NEW_KEY", category="scd2_new", target_step="build_scd2_history",
                         targeted_rule="Single event creates version 1 with sentinel 9999-12-31 23:59:59 and is_current=1",
                         source_table="src_financial_txns", mutations={"Sender_Account_ID": "SYNTH_ACC_NEW"}),
            EdgeCaseSpec(case_id="B_SCD2_UNCHANGED_COLLAPSE", category="scd2_unchanged", target_step="filter_state_changes",
                         targeted_rule="Consecutive identical states collapse via LAG change detection",
                         source_table="src_financial_txns", mutations={"Sender_Account_ID": "SYNTH_ACC_UNCH"}),
            EdgeCaseSpec(case_id="B_SCD2_REVERTED_STATE", category="scd2_reinsert", target_step="build_scd2_history",
                         targeted_rule="LOW->HIGH->LOW produces 3 distinct SCD2 versions",
                         source_table="src_financial_txns", mutations={"Sender_Account_ID": "SYNTH_ACC_REV"}),
            EdgeCaseSpec(case_id="B_TIMESTAMP_TIE_AND_THRESHOLDS", category="thresholds_and_ties", target_step="derive_risk_state",
                         targeted_rule="Tie-break by Transaction_ID + exact >=25.0 / >=70.0 / >=100000.0 boundaries",
                         source_table="src_financial_txns", mutations={"Sender_Account_ID": "SYNTH_ACC_TIE"}),
            EdgeCaseSpec(case_id="B_NULL_MEASURES", category="nulls", target_step="derive_risk_state",
                         targeted_rule="NULL risk/balance measures resolve cleanly to ELSE branches",
                         source_table="src_financial_txns", mutations={"Sender_Account_ID": "SYNTH_ACC_NULL"}),
        ]

    elif pid == "pipeline_c_merchant_tier_agg":
        txns = [dict(r) for r in baseline_data["src_bank_txns"][:100]]
        cust_ids = {r["customer_id"] for r in txns if r["customer_id"] is not None}
        custs = [dict(r) for r in baseline_data["src_bank_customers"] if r["customer_id"] in cust_ids]
        # Remove customer_id=0 if present & add duplicate/known synthetic customer 9000001
        custs = [c for c in custs if c["customer_id"] != 0]
        custs.append({"customer_id": 9000001})

        def _make_c(tid: int, cid: int | None, amt: float, cat: str, fraud: int, yr: int, mo: int) -> dict[str, Any]:
            return {
                "transaction_id": tid,
                "customer_id": cid,
                "transaction_timestamp": f"{yr:04d}-{mo:02d}-15T00:00:00.000+02:00",
                "amount": amt,
                "merchant_category": cat,
                "is_fraud": fraud,
                "year": yr,
                "month": mo,
            }

        synth_c = [
            # 1. Integer division trap: 1 fraud out of 3 txns => (1*100)//3 == 33 (not 33.3333)
            _make_c(9000001, 0, 100.0, "electronics", 1, 2024, 1),
            _make_c(9000002, None, 499.99, "electronics", 0, 2024, 1),
            _make_c(9000003, 0, 500.00, "electronics", 0, 2024, 1),  # >= 500.0 boundary!
            # 2. .5 rounding + 0-fraud group
            _make_c(9000004, 9000001, 10.20, "travel", 0, 2024, 2),
            _make_c(9000005, 9000001, 20.00, "travel", 0, 2024, 2),
            # 3. GOLD (>= 1,000,000) & PLATINUM (>= 5,000,000) volume tiers + negative edge
            _make_c(9000006, 9000001, 1000000.0, "fashion", 1, 2024, 3),
            _make_c(9000007, 9000001, 5000000.0, "gaming", 1, 2024, 4),
            _make_c(9000008, 9000001, -10.0, "grocery", 0, 2024, 5),
        ]
        edge_data = {"src_bank_txns": txns + synth_c, "src_bank_customers": custs}
        specs = [
            EdgeCaseSpec(case_id="C_NULL_AND_UNREGISTERED_JOIN", category="nulls_left_join", target_step="join_customer_master",
                         targeted_rule="LEFT JOIN keeps customer_id=0 and NULL customer_id as UNREGISTERED",
                         source_table="src_bank_txns", mutations={"customer_id": 0}),
            EdgeCaseSpec(case_id="C_INT_DIVISION_TRAP", category="integer_division", target_step="agg_category_monthly",
                         targeted_rule="T-SQL integer division (SUM(is_fraud)*100)//COUNT(*) truncates 33.33->33",
                         source_table="src_bank_txns", mutations={"is_fraud": 1}),
            EdgeCaseSpec(case_id="C_CATEGORY_AND_VOLUME_TIERS", category="thresholds_and_rounding", target_step="derive_fee_components",
                         targeted_rule="electronics>=500.0 rate, ROUND(...,2) on .5 boundaries, GOLD>=1M / PLATINUM>=5M tiers",
                         source_table="src_bank_txns", mutations={"amount": 500.0}),
            EdgeCaseSpec(case_id="C_ZERO_FRAUD_AND_NEGATIVE", category="empty_and_negatives", target_step="agg_category_monthly",
                         targeted_rule="0 fraud group + negative amount handling",
                         source_table="src_bank_txns", mutations={"amount": -10.0, "is_fraud": 0}),
        ]

    # Ensure deterministic ordering across runs
    _ = rng.random()
    return edge_data, specs


def _build_scale_tier(
    graph: LineageGraph,
    baseline_data: dict[str, list[dict[str, Any]]],
    scale_rows: int = 100_000,
) -> dict[str, list[dict[str, Any]]]:
    """Build a 100k-row scale sanity dataset preserving baseline dimension joins."""
    pid = graph.pipeline_id
    scale_data: dict[str, list[dict[str, Any]]] = {k: list(v) for k, v in baseline_data.items()}

    if pid == "pipeline_a_fraud_enrichment":
        base = baseline_data["src_transactions"]
        n = len(base)
        scaled = []
        for i in range(scale_rows):
            r = dict(base[i % n])
            r["transaction_id"] = f"SCALE_T{i:07d}"
            scaled.append(r)
        scale_data["src_transactions"] = scaled
    elif pid == "pipeline_b_account_risk_scd2":
        base = baseline_data["src_financial_txns"]
        n = len(base)
        scaled = []
        for i in range(scale_rows):
            r = dict(base[i % n])
            r["Transaction_ID"] = f"SCALE_FT{i:07d}"
            # Spread across 10,000 synthetic accounts to preserve realistic window fan-out
            r["Sender_Account_ID"] = f"ACC_{i % 10000:05d}"
            scaled.append(r)
        scale_data["src_financial_txns"] = scaled
    elif pid == "pipeline_c_merchant_tier_agg":
        base = baseline_data["src_bank_txns"]
        n = len(base)
        scaled = []
        for i in range(scale_rows):
            r = dict(base[i % n])
            r["transaction_id"] = 2_000_000 + i
            scaled.append(r)
        scale_data["src_bank_txns"] = scaled
    return scale_data


def generate_test_data(
    graph: LineageGraph,
    run_id: str,
    *,
    runs_dir: str | Path = "runs",
    seed: int = 42,
    scale_rows: int = 100_000,
    llm_mode: str | None = None,
    cache_dir: str | Path = "cache",
) -> dict[str, Any]:
    """Generate baseline, edge_cases, and scale Parquet tiers + manifest.json."""
    emit_event(
        run_id,
        "tester",
        "start",
        f"Generating 3-tier Parquet test data for {graph.pipeline_id}",
        {"seed": seed, "scale_rows": scale_rows},
        runs_dir=runs_dir,
    )

    data_root = Path(runs_dir) / run_id / "data"
    baseline_data: dict[str, list[dict[str, Any]]] = {}
    profiles: dict[str, dict[str, Any]] = {}

    for src in graph.sources:
        csv_path = DATASET_FILE_MAP[src.table]
        if graph.pipeline_id == "pipeline_c_merchant_tier_agg" and src.name == "src_bank_txns":
            rows = _load_csv_rows(
                csv_path,
                src,
                limit=10_000,
                seed=seed,
                sample_mode="reservoir",
                required_predicate=lambda r: r.get("customer_id") == 0,
            )
        else:
            rows = _load_csv_rows(csv_path, src)
        baseline_data[src.name] = rows
        profiles[src.name] = _profile_rows(rows, src)

    llm_proposals = propose_edge_cases_with_llm(
        graph, profiles, llm_mode=llm_mode, cache_dir=cache_dir
    )
    edge_data, edge_specs = _deterministic_edge_cases_for_pipeline(graph, baseline_data, seed=seed)

    # Merge any validated LLM proposals into the edge_cases tier cleanly
    src_by_name = {s.name: s for s in graph.sources}
    for prop in llm_proposals:
        target_list = edge_data.get(prop.source_table)
        if target_list:
            template = dict(target_list[0])
            template.update(prop.mutations)
            # Ensure unique synthetic primary key on first string/id column
            first_col = src_by_name[prop.source_table].columns[0]
            if "string" in first_col.type.lower():
                template[first_col.name] = f"SYNTH_LLM_{prop.case_id}"
            target_list.append(template)
            edge_specs.append(prop)

    scale_data = _build_scale_tier(graph, baseline_data, scale_rows=scale_rows)

    tiers = {"baseline": baseline_data, "edge_cases": edge_data, "scale": scale_data}
    manifest_tiers: dict[str, dict[str, Any]] = {}
    for tier_name, tables in tiers.items():
        manifest_tiers[tier_name] = {}
        for src in graph.sources:
            out_pq = data_root / tier_name / f"{src.name}.parquet"
            _write_parquet(tables[src.name], src, out_pq)
            manifest_tiers[tier_name][src.name] = {
                "table": src.table,
                "parquet_path": str(out_pq),
                "row_count": len(tables[src.name]),
            }

    manifest = {
        "run_id": run_id,
        "pipeline_id": graph.pipeline_id,
        "seed": seed,
        "tiers": manifest_tiers,
        "edge_cases": [s.model_dump() for s in edge_specs],
        "llm_proposed_count": len(llm_proposals),
    }
    manifest_path = data_root / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    emit_event(
        run_id,
        "tester",
        "progress",
        f"Generated Parquet tiers (edge_cases={len(edge_specs)}, llm_proposals={len(llm_proposals)})",
        {"manifest_path": str(manifest_path)},
        runs_dir=runs_dir,
    )
    return manifest
