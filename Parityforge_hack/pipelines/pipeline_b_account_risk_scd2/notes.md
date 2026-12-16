# Pipeline B: AML Account Risk SCD Type 2 (`pipeline_b_account_risk_scd2`)

**Industry Domain:** Financial Services — Anti-Money Laundering (AML) & Account Risk History  
**Source Table:** `dataset-3/Financial_Transactions.csv`  
**Target Table:** `dim_account_risk_scd2`

## Intentional Tricky Legacy Semantics

1. **Consecutive Unchanged State Collapsing (`LAG` Change Detection):**
   - An SCD Type 2 dimension must **not** create a new version when an account performs another transaction with the exact same `(risk_band, balance_tier, monitoring_flag)` tuple.
   - `LAG(...)` compares each event against the immediate predecessor; `prev_risk_band IS NULL` ensures the initial row is retained.
2. **Timestamp Collision Tie-Breaking:**
   - In `dataset-3/Financial_Transactions.csv`, 12,000 rows have only 11,995 distinct `Transaction_Timestamp` values (5 timestamp ties).
   - Window sorting uses deterministic composite ordering `(event_ts ASC, last_txn_id ASC)` so Spark partitions do not shuffle tied timestamps non-deterministically.
3. **Closed-Interval `effective_to` Minus 1 Second (`DATEADD(SECOND, -1, LEAD(...))`):**
   - T-SQL uses `DATEADD(SECOND, -1, next_event_ts)` to produce non-overlapping `[effective_from, effective_to]` closed intervals.
   - In PySpark, timestamp arithmetic requires `F.expr("lead_ts - INTERVAL 1 SECOND")` or `F.timestamp_seconds(F.unix_timestamp(...) - 1)` — naive `datediff` or `date_sub` only supports whole days!
4. **Open-Ended Sentinel Date (`9999-12-31 23:59:59`):**
   - Current records receive `effective_to = '9999-12-31 23:59:59'` and `is_current = 1`. Note that Spark's legacy pandas/Arrow timestamp conversion can overflow on year `9999` if converted to nanosecond `datetime64[ns]` (max year `2262`) — parity comparison must handle string/microsecond timestamps safely!
