"""Pure, deterministic, null-safe, order-insensitive comparator producing DiffResult."""

from __future__ import annotations

import hashlib
import json
import math
from collections import Counter, defaultdict
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Sequence

from core.schema import ColumnMismatch, DiffResult


def _is_null(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, float) and math.isnan(val):
        return True
    return False


def _normalize_scalar(val: Any) -> Any:
    """Normalize dates, timestamps, Decimals, bools, and strings for canonical comparison."""
    if _is_null(val):
        return None
    if isinstance(val, datetime):
        return val.replace(tzinfo=None, microsecond=0).isoformat(sep=" ")
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, Decimal):
        return float(val)
    if isinstance(val, bool):
        return int(val)
    if isinstance(val, (int, float)):
        return val
    return str(val)


def _values_equal(a: Any, b: Any, tolerance: float = 0.0) -> bool:
    """Null-safe scalar equality with configurable numeric tolerance (default exact)."""
    na = _normalize_scalar(a)
    nb = _normalize_scalar(b)
    if na is None and nb is None:
        return True
    if na is None or nb is None:
        return False
    if isinstance(na, (int, float)) and isinstance(nb, (int, float)):
        if tolerance <= 0.0:
            return na == nb
        return abs(float(na) - float(nb)) <= tolerance
    return na == nb


def _canonical_row_hash(row: dict[str, Any], columns: Sequence[str]) -> str:
    """Compute order-insensitive deterministic hash of a row across specified columns."""
    normalized = {c: _normalize_scalar(row.get(c)) for c in columns}
    payload = json.dumps(normalized, sort_keys=True, ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _extract_key(row: dict[str, Any], key_columns: Sequence[str] | None, all_columns: Sequence[str]) -> str:
    if key_columns:
        key_tuple = tuple(_normalize_scalar(row.get(k)) for k in key_columns)
        return json.dumps(key_tuple, ensure_ascii=True)
    return _canonical_row_hash(row, all_columns)


def diff_records(
    target: str,
    legacy_rows: Sequence[dict[str, Any]],
    new_rows: Sequence[dict[str, Any]],
    *,
    key_columns: Sequence[str] | None = None,
    tolerance: float = 0.0,
    max_examples: int = 5,
) -> DiffResult:
    """Compare legacy baseline records against migrated records and return a DiffResult.

    - Order-insensitive across rows
    - Null-safe (None == None, None != 0)
    - Uses business key_columns when provided, or full-row canonical hash otherwise
    - Supports configurable numeric tolerance (default 0.0 = exact)
    """
    all_cols_set: set[str] = set()
    for r in legacy_rows:
        all_cols_set.update(r.keys())
    for r in new_rows:
        all_cols_set.update(r.keys())
    all_columns = sorted(all_cols_set)

    row_count_legacy = len(legacy_rows)
    row_count_new = len(new_rows)

    if not key_columns:
        # Full-row multiset hash comparison
        legacy_hashes = Counter(_canonical_row_hash(r, all_columns) for r in legacy_rows)
        new_hashes = Counter(_canonical_row_hash(r, all_columns) for r in new_rows)

        missing_rows = sum((legacy_hashes - new_hashes).values())
        extra_rows = sum((new_hashes - legacy_hashes).values())

        col_mismatches: list[ColumnMismatch] = []
        if missing_rows or extra_rows:
            legacy_only = [
                r for r in legacy_rows
                if legacy_hashes[_canonical_row_hash(r, all_columns)] > new_hashes[_canonical_row_hash(r, all_columns)]
            ]
            new_only = [
                r for r in new_rows
                if new_hashes[_canonical_row_hash(r, all_columns)] > legacy_hashes[_canonical_row_hash(r, all_columns)]
            ]
            pair_count = min(len(legacy_only), len(new_only))
            for col in all_columns:
                examples: list[dict[str, Any]] = []
                diff_cnt = 0
                for idx in range(pair_count):
                    lv = legacy_only[idx].get(col)
                    nv = new_only[idx].get(col)
                    if not _values_equal(lv, nv, tolerance=tolerance):
                        diff_cnt += 1
                        if len(examples) < max_examples:
                            examples.append({"row_index": idx, "legacy": _normalize_scalar(lv), "new": _normalize_scalar(nv)})
                if diff_cnt > 0:
                    col_mismatches.append(ColumnMismatch(column=col, count=diff_cnt, examples=examples))

        passed = (
            row_count_legacy == row_count_new
            and missing_rows == 0
            and extra_rows == 0
            and len(col_mismatches) == 0
        )
        return DiffResult(
            target=target,
            row_count_legacy=row_count_legacy,
            row_count_new=row_count_new,
            missing_rows=missing_rows,
            extra_rows=extra_rows,
            column_mismatches=col_mismatches,
            passed=passed,
        )

    # Keyed comparison (with deterministic occurrence disambiguation for duplicate keys)
    def _group_by_key(rows: Sequence[dict[str, Any]]) -> dict[tuple[str, int], dict[str, Any]]:
        buckets: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for r in rows:
            buckets[_extract_key(r, key_columns, all_columns)].append(r)
        indexed: dict[tuple[str, int], dict[str, Any]] = {}
        for k, group in buckets.items():
            # Deterministic sort within duplicate key buckets using full row hash
            group_sorted = sorted(group, key=lambda r: _canonical_row_hash(r, all_columns))
            for occ, row in enumerate(group_sorted):
                indexed[(k, occ)] = row
        return indexed

    legacy_map = _group_by_key(legacy_rows)
    new_map = _group_by_key(new_rows)

    legacy_keys = set(legacy_map.keys())
    new_keys = set(new_map.keys())
    missing_keys = legacy_keys - new_keys
    extra_keys = new_keys - legacy_keys
    common_keys = sorted(legacy_keys & new_keys)

    col_counts: dict[str, int] = defaultdict(int)
    col_examples: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for k in common_keys:
        lr = legacy_map[k]
        nr = new_map[k]
        key_repr = {kc: _normalize_scalar(lr.get(kc)) for kc in key_columns}
        for col in all_columns:
            lv = lr.get(col)
            nv = nr.get(col)
            if not _values_equal(lv, nv, tolerance=tolerance):
                col_counts[col] += 1
                if len(col_examples[col]) < max_examples:
                    col_examples[col].append(
                        {
                            "key": key_repr,
                            "legacy": _normalize_scalar(lv),
                            "new": _normalize_scalar(nv),
                        }
                    )

    col_mismatches = [
        ColumnMismatch(column=col, count=col_counts[col], examples=col_examples[col])
        for col in sorted(col_counts.keys())
    ]

    missing_rows = len(missing_keys)
    extra_rows = len(extra_keys)
    passed = (
        row_count_legacy == row_count_new
        and missing_rows == 0
        and extra_rows == 0
        and len(col_mismatches) == 0
    )
    return DiffResult(
        target=target,
        row_count_legacy=row_count_legacy,
        row_count_new=row_count_new,
        missing_rows=missing_rows,
        extra_rows=extra_rows,
        column_mismatches=col_mismatches,
        passed=passed,
    )
