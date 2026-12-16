# ParityForge Proof Report — `pipeline_b_account_risk_scd2`

- **Run ID:** `demo_clean_b`
- **Overall Verdict:** `PASS`
- **Confidence Score:** **100.00 / 100.0**
- **Fix Iterations Used:** `0 / 5`
- **Scale (100k) Runtime:** Legacy `2.11s` vs PySpark `18.90s`

## Per-Target Diff Summary

| Tier | Target | Legacy Rows | PySpark Rows | Missing | Extra | Col Mismatches | Status |
|---|---|---:|---:|---:|---:|---:|---|
| edge_cases | `dim_account_risk_scd2` | 52 | 52 | 0 | 0 | 0 | PASS |
| baseline | `dim_account_risk_scd2` | 7872 | 7872 | 0 | 0 | 0 | PASS |
| scale | `dim_account_risk_scd2` | 48160 | 48160 | 0 | 0 | 0 | PASS |

## Edge-Case Coverage Matrix

| Case ID | Category | Targeted Rule | Status | Details |
|---|---|---|---|---|
| `B_SCD2_NEW_KEY` | scd2_new | Single event creates version 1 with sentinel 9999-12-31 23:59:59 and is_current=1 | PASS | Exact parity |
| `B_SCD2_UNCHANGED_COLLAPSE` | scd2_unchanged | Consecutive identical states collapse via LAG change detection | PASS | Exact parity |
| `B_SCD2_REVERTED_STATE` | scd2_reinsert | LOW->HIGH->LOW produces 3 distinct SCD2 versions | PASS | Exact parity |
| `B_TIMESTAMP_TIE_AND_THRESHOLDS` | thresholds_and_ties | Tie-break by Transaction_ID + exact >=25.0 / >=70.0 / >=100000.0 boundaries | PASS | Exact parity |
| `B_NULL_MEASURES` | nulls | NULL risk/balance measures resolve cleanly to ELSE branches | PASS | Exact parity |
| `LLM_B_EXACT_BALANCE_THRESHOLD` | boundary_threshold | Balance_After >= 100000.0 assigns WHALE tier | PASS | Exact parity |
