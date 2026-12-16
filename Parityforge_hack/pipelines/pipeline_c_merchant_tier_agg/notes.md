# Pipeline C: Merchant Tiered Settlement Aggregation (`pipeline_c_merchant_tier_agg`)

**Industry Domain:** Financial Services — Retail Banking & Merchant Fee/Fraud Settlement  
**Source Tables:** `dataset-2/transactions.csv`, `dataset-2/customers.csv`  
**Target Table:** `agg_merchant_monthly_settlement`

## Intentional Tricky Legacy Semantics

1. **T-SQL Integer-Division Trap (`(SUM(is_fraud) * 100) / NULLIF(COUNT(*), 0)`):**
   - In SQL Server (T-SQL), dividing two integer types (`BIGINT / BIGINT`) performs **truncating integer division** (e.g., `49 * 100 / 1000 = 4`).
   - In PySpark / Spark SQL (and DuckDB `/`!), `a / b` promotes integers to `DOUBLE` (`4.9`)!
   - ParityForge must detect integer-typed `/` division in T-SQL and emit `F.floor(num / den)` or `CAST(... AS BIGINT)` / `//` in DuckDB & PySpark so legacy parity holds, while keeping `fraud_rate_exact_pct` as floating/decimal division.
2. **Unmatched Customer Key (`customer_id = 0`) NULL Handling:**
   - `dataset-2/customers.csv` spans `1..60000` while `dataset-2/transactions.csv` spans `0..59999`.
   - Every transaction for `customer_id = 0` produces `matched_customer_id IS NULL` on `LEFT JOIN`, splitting aggregations cleanly into `'REGISTERED'` vs `'UNREGISTERED'` buckets instead of silently dropping rows via an `INNER JOIN`.
3. **Multi-Tiered Business Rules & Boundary Conditions:**
   - Transaction-level `interchange_rate` depends on both `merchant_category` and `amount >= 500.0` (`>=` vs `>` boundary).
   - Monthly `volume_tier` and `tier_rebate_amt` depend on `SUM(amount)` thresholds (`5,000,000` and `1,000,000`).
4. **Rounding Semantics (`ROUND(..., 2)`):**
   - T-SQL `ROUND` uses half-away-from-zero for decimal/numeric types (`bround` vs `round` in Spark — Spark `F.round` uses `HALF_UP` for positive floats, while Python `round()` uses half-to-even).
5. **Reserved-Word Quoting (`[year]`, `[month]`):**
   - T-SQL bracketed identifiers `[year]` and `[month]` must be unquoted/adapted for Spark SQL and DuckDB.
