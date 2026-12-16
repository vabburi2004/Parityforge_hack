# ParityForge Verification & Proof Results

> **"We don't ask you to trust the migration. We prove it."**

All metrics below are **real observed outputs** recorded on `2026-12-13` using Python `3.11.9`, DuckDB CLI `v2.0.1`, PySpark `4.3.0` (local mode on Eclipse Temurin JDK `17.0.21`), and `verify/differ.py` with **exact comparison (`tolerance=0.0`)**.

---

## 1. End-to-End Orchestrator Results (100,000-Row Scale Tier, `mode=replay`)

| Run ID | Pipeline | Mode / Scenario | Edge Cases Tested | Initial Mismatches Found | Fix Iterations | Confidence Score | Scale (100k) DuckDB Runtime | Scale (100k) PySpark Runtime | Total E2E Runtime | Verdict |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---|
| `demo_clean_a` | `pipeline_a_fraud_enrichment` | Clean compiler output | 5 | 0 | 0 | **100.00 / 100** | 2.33s | 25.59s | 83.08s | **PASS** |
| `demo_clean_b` | `pipeline_b_account_risk_scd2` | Clean compiler output | 6 | 0 | 0 | **100.00 / 100** | 2.11s | 18.90s | 63.18s | **PASS** |
| `demo_clean_c` | `pipeline_c_merchant_tier_agg` | Clean compiler output | 5 | 0 | 0 | **100.00 / 100** | 1.91s | 20.03s | 73.65s | **PASS** |
| `demo_flaw_b` | `pipeline_b_account_risk_scd2` | Seeded flaw (`effective_to` off by +1s) | 6 | **6,115** (39 edge + 6,076 baseline `effective_to` diffs) | **1** | **98.00 / 100** | 1.96s | 18.40s | 97.06s | **PASS** |

---

## 2. Output Row Counts Verified Across Tiers

| Pipeline | Target Table | `edge_cases` Rows (Legacy / PySpark) | `baseline` Rows (Legacy / PySpark) | `scale` Rows (Legacy / PySpark) |
|---|---|---:|---:|---:|
| `pipeline_a_fraud_enrichment` | `fact_enriched_transactions` | 27 / 27 | 6,669 / 6,669 | 66,690 / 66,690 |
| `pipeline_b_account_risk_scd2` | `dim_account_risk_scd2` | 52 / 52 | 7,872 / 7,872 | 48,160 / 48,160 |
| `pipeline_c_merchant_tier_agg` | `agg_merchant_monthly_settlement` | 65 / 65 | 69 / 69 | 69 / 69 |

---

## 3. Seeded-Flaw Detection & Automated Fixer Coverage (`pytest`)

All 28 `pytest` unit and integration tests passed in **545.71s (`9m 05s`)**:
- **Pipeline A (`LEFT` vs `INNER` join on `agg_device_posture`):** Detected dropped rows (`missing_rows > 0`) on `edge_cases` and `baseline`; Fixer restored `how='left'` in 1 iteration (`98.00 / 100`).
- **Pipeline B (SCD2 `effective_to` off-by-one second):** Detected 39 `effective_to` mismatches in `edge_cases` and 6,076 in `baseline`; Fixer restored `TIMESTAMPADD(SECOND, -1, ...)` in 1 iteration (`98.00 / 100`).
- **Pipeline C (T-SQL integer-division trap `/` vs `DIV`):** Detected `fraud_rate_truncated_int_pct` mismatches on `edge_cases` and `baseline`; Fixer restored Spark `DIV` in 1 iteration (`98.00 / 100`).

---

## 4. Real Parity Findings Surfaced During Build & Verification

1. **IEEE-754 Binary-Float Rounding Drift (`ROUND(..., 2)`):** Initial live verification on `pipeline_a_fraud_enrichment` caught 1 `edge_cases` mismatch (`SYNTH_A_02`: `102.7` vs `102.71`) and 29 `baseline` mismatches (e.g., `T00000155`: `18285.79` vs `18285.8`) because Spark SQL's `ROUND(DOUBLE, 2)` applies `BigDecimal.valueOf(double)` (`Double.toString`) before `HALF_UP`, whereas DuckDB rounds the exact binary float. Updating `core/builder.py` to register `pf_round` achieved 0 mismatches across all 66,690 scale rows at `tolerance=0.0`.
2. **Windows `datetime.fromtimestamp` Overflow on SCD2 Sentinel (`9999-12-31 23:59:59`):** Spark `df.collect()` raised `OSError: [Errno 22] Invalid argument` on Windows C runtime for year `9999` timestamps. Formatting `TimestampType` columns as ISO strings prior to collection in `verify/runner.py` resolved this cleanly across all SCD2 rows.
