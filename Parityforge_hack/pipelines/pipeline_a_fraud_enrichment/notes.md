# Pipeline A: Card & Digital Banking Fraud Enrichment (`pipeline_a_fraud_enrichment`)

**Industry Domain:** Financial Services — Card Payments & Fraud Operations  
**Source Tables:** `dataset-1/transactions.csv`, `dataset-1/customers.csv`, `dataset-1/merchants.csv`, `dataset-1/devices.csv`  
**Target Table:** `fact_enriched_transactions`

## Intentional Tricky Legacy Semantics

1. **Many-to-Many Join Fan-Out Prevention (`devices.csv`):**
   - `dataset-1/devices.csv` has up to 7 devices per `customer_id`, and 227 customers have **zero** devices.
   - Joining `transactions` directly to `devices` would multiply transaction row counts. SSIS uses an `Aggregate` (`agg_device_posture`) before a `LEFT JOIN` so unmatched customers yield `NULL` for `has_rooted_device`, which must then be coalesced to `0`.
2. **High NULL Rate on `loan_status` (`33.60%` NULL):**
   - `ISNULL(loan_status, 'No_Loan')` in T-SQL / `ISNULL(loan_status) ? "No_Loan" : loan_status` in SSIS Derived Column.
   - In PySpark, `pyspark.sql.functions.isnull` returns a *boolean* rather than coalescing! Migrators frequently confuse T-SQL `ISNULL(a, b)` with Spark `isnull(a)` instead of `coalesce(a, lit(b))`.
3. **T-SQL Dialect Functions (`IIF`, `DATEDIFF`, `NULLIF`, Bracketed Identifiers):**
   - `[timestamp]` uses T-SQL bracket quoting for a reserved keyword.
   - `DATEDIFF(DAY, start_date, end_date)` counts day boundaries in T-SQL (`datediff(end_date, start_date)` in Spark reverses argument order!).
   - `IIF(cond, a, b)` is T-SQL shorthand not natively available in older Spark SQL without `IF(...)` or `CASE WHEN`.
4. **Division-by-Zero Guard (`NULLIF`):**
   - `amount / NULLIF(average_spending_30d, 0.0)` returns `NULL` rather than raising a runtime error or `Infinity`.
5. **Conditional Split Exclusion:**
   - Drops `'Refund'` transactions (`3,331` of `10,000` rows), keeping only `'Purchase'` and `'Transfer'` rows (`6,669` expected rows).
