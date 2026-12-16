# ParityForge Proof Report — `pipeline_a_fraud_enrichment`

- **Run ID:** `demo_clean_a`
- **Overall Verdict:** `PASS`
- **Confidence Score:** **100.00 / 100.0**
- **Fix Iterations Used:** `0 / 5`
- **Scale (100k) Runtime:** Legacy `2.33s` vs PySpark `25.59s`

## Per-Target Diff Summary

| Tier | Target | Legacy Rows | PySpark Rows | Missing | Extra | Col Mismatches | Status |
|---|---|---:|---:|---:|---:|---:|---|
| edge_cases | `fact_enriched_transactions` | 27 | 27 | 0 | 0 | 0 | PASS |
| baseline | `fact_enriched_transactions` | 6669 | 6669 | 0 | 0 | 0 | PASS |
| scale | `fact_enriched_transactions` | 66690 | 66690 | 0 | 0 | 0 | PASS |

## Edge-Case Coverage Matrix

| Case ID | Category | Targeted Rule | Status | Details |
|---|---|---|---|---|
| `A_NULL_JOIN_AND_ZERO_DENOM` | nulls_and_zero_div | NULL customer_id LEFT JOIN + NULLIF(average_spending_30d, 0.0) | PASS | Exact parity |
| `A_DUPLICATE_DEVICES_NO_FANOUT` | duplicate_keys | Pre-aggregate devices per customer_id without fan-out | PASS | Exact parity |
| `A_FILTER_BOUNDARIES_NEG_AND_DATE` | thresholds_negatives_dates | transaction_type IN ('Purchase','Transfer'), amount > 0, timestamp >= 2025-01-01 | PASS | Exact parity |
| `A_HALF_ROUNDING_AND_RISK_TIER` | rounding_and_thresholds | ROUND(..., 2) half-rounding + fraud_probability/merchant_risk thresholds | PASS | Exact parity |
| `LLM_A_CASE_INSENSITIVE_COUNTRY` | string_case_boundary | UPPER(IP_country) <> UPPER(customer_country) cross-border check | PASS | Exact parity |
