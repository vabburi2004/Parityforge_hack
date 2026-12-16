# ParityForge Proof Report — `pipeline_c_merchant_tier_agg`

- **Run ID:** `demo_clean_c`
- **Overall Verdict:** `PASS`
- **Confidence Score:** **100.00 / 100.0**
- **Fix Iterations Used:** `0 / 5`
- **Scale (100k) Runtime:** Legacy `1.91s` vs PySpark `20.03s`

## Per-Target Diff Summary

| Tier | Target | Legacy Rows | PySpark Rows | Missing | Extra | Col Mismatches | Status |
|---|---|---:|---:|---:|---:|---:|---|
| edge_cases | `agg_merchant_monthly_settlement` | 65 | 65 | 0 | 0 | 0 | PASS |
| baseline | `agg_merchant_monthly_settlement` | 69 | 69 | 0 | 0 | 0 | PASS |
| scale | `agg_merchant_monthly_settlement` | 69 | 69 | 0 | 0 | 0 | PASS |

## Edge-Case Coverage Matrix

| Case ID | Category | Targeted Rule | Status | Details |
|---|---|---|---|---|
| `C_NULL_AND_UNREGISTERED_JOIN` | nulls_left_join | LEFT JOIN keeps customer_id=0 and NULL customer_id as UNREGISTERED | PASS | Exact parity |
| `C_INT_DIVISION_TRAP` | integer_division | T-SQL integer division (SUM(is_fraud)*100)//COUNT(*) truncates 33.33->33 | PASS | Exact parity |
| `C_CATEGORY_AND_VOLUME_TIERS` | thresholds_and_rounding | electronics>=500.0 rate, ROUND(...,2) on .5 boundaries, GOLD>=1M / PLATINUM>=5M tiers | PASS | Exact parity |
| `C_ZERO_FRAUD_AND_NEGATIVE` | empty_and_negatives | 0 fraud group + negative amount handling | PASS | Exact parity |
| `LLM_C_ELECTRONICS_THRESHOLD` | boundary_threshold | electronics with amount >= 500.0 uses 0.0225 interchange rate | PASS | Exact parity |
