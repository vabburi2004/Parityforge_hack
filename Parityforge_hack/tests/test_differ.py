"""Unit tests for verify.differ pure parity comparison functions."""

from __future__ import annotations

from datetime import datetime

from verify.differ import diff_records


def test_differ_order_insensitive_and_null_safe() -> None:
    legacy = [
        {"id": 1, "val": None, "ts": datetime(2025, 1, 1, 12, 0, 0), "amt": 10.5},
        {"id": 2, "val": "ok", "ts": "2025-01-02 00:00:00", "amt": 20.0},
    ]
    new = [
        {"id": 2, "val": "ok", "ts": datetime(2025, 1, 2, 0, 0, 0), "amt": 20.0},
        {"id": 1, "val": float("nan"), "ts": "2025-01-01 12:00:00", "amt": 10.5},
    ]
    res = diff_records("tbl", legacy, new, key_columns=["id"])
    assert res.passed is True
    assert res.missing_rows == 0
    assert res.extra_rows == 0
    assert res.column_mismatches == []


def test_differ_null_vs_zero_fails() -> None:
    legacy = [{"id": 1, "amt": None}]
    new = [{"id": 1, "amt": 0}]
    res = diff_records("tbl", legacy, new, key_columns=["id"])
    assert res.passed is False
    assert len(res.column_mismatches) == 1
    assert res.column_mismatches[0].column == "amt"
    assert res.column_mismatches[0].count == 1


def test_differ_missing_extra_and_example_cap() -> None:
    legacy = [{"id": i, "score": i * 10} for i in range(1, 10)]
    new = [{"id": i, "score": i * 10 + 1} for i in range(2, 11)]
    res = diff_records("tbl", legacy, new, key_columns=["id"], max_examples=5)
    assert res.passed is False
    assert res.missing_rows == 1  # id=1
    assert res.extra_rows == 1    # id=10
    assert len(res.column_mismatches) == 1
    assert res.column_mismatches[0].column == "score"
    assert res.column_mismatches[0].count == 8
    assert len(res.column_mismatches[0].examples) == 5


def test_differ_configurable_numeric_tolerance() -> None:
    legacy = [{"id": 1, "x": 100.005}]
    new = [{"id": 1, "x": 100.006}]
    exact = diff_records("tbl", legacy, new, key_columns=["id"], tolerance=0.0)
    assert exact.passed is False

    approx = diff_records("tbl", legacy, new, key_columns=["id"], tolerance=0.01)
    assert approx.passed is True


def test_differ_unkeyed_full_row_hash_and_duplicate_keys() -> None:
    legacy = [{"k": "A", "v": 1}, {"k": "A", "v": 2}]
    new = [{"k": "A", "v": 2}, {"k": "A", "v": 1}]
    assert diff_records("tbl", legacy, new).passed is True
    assert diff_records("tbl", legacy, new, key_columns=["k"]).passed is True

    new_bad = [{"k": "A", "v": 1}, {"k": "A", "v": 99}]
    res = diff_records("tbl", legacy, new_bad, key_columns=["k"])
    assert res.passed is False
    assert res.column_mismatches[0].column == "v"
