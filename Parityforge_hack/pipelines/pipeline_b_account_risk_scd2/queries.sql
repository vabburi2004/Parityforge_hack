-- Pipeline B: AML Account Risk Slowly Changing Dimension Type 2 (T-SQL)
-- Source: dataset_3.Financial_Transactions
-- Target: dbo.dim_account_risk_scd2

WITH derive_risk_state AS (
    SELECT
        Sender_Account_ID AS account_id,
        Transaction_ID AS last_txn_id,
        CAST(Transaction_Timestamp AS DATETIME2) AS event_ts,
        CASE
            WHEN Sender_Account_Risk_Score >= 50.0 OR IP_Risk_Score >= 70.0 THEN 'HIGH'
            WHEN Sender_Account_Risk_Score >= 25.0 THEN 'MEDIUM'
            ELSE 'LOW'
        END AS risk_band,
        CASE
            WHEN Balance_After >= 100000.0 THEN 'WHALE'
            WHEN Balance_After >= 10000.0 THEN 'CORE'
            ELSE 'LOW_BAL'
        END AS balance_tier,
        CASE
            WHEN Cross_Region_Flag = 1 AND Rapid_Transfer_Flag = 1 THEN 'ENHANCED_AML'
            ELSE 'STANDARD'
        END AS monitoring_flag
    FROM dataset_3.Financial_Transactions
),
lagged_states AS (
    SELECT
        account_id,
        last_txn_id,
        event_ts,
        risk_band,
        balance_tier,
        monitoring_flag,
        LAG(risk_band) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC) AS prev_risk_band,
        LAG(balance_tier) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC) AS prev_balance_tier,
        LAG(monitoring_flag) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC) AS prev_monitoring_flag
    FROM derive_risk_state
),
filter_state_changes AS (
    SELECT
        account_id,
        last_txn_id,
        event_ts,
        risk_band,
        balance_tier,
        monitoring_flag
    FROM lagged_states
    WHERE prev_risk_band IS NULL
       OR risk_band <> prev_risk_band
       OR balance_tier <> prev_balance_tier
       OR monitoring_flag <> prev_monitoring_flag
),
build_scd2_history AS (
    SELECT
        account_id,
        ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC) AS version_seq,
        risk_band,
        balance_tier,
        monitoring_flag,
        last_txn_id,
        event_ts AS effective_from,
        COALESCE(
            DATEADD(SECOND, -1, LEAD(event_ts) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC)),
            CAST('9999-12-31 23:59:59' AS DATETIME2)
        ) AS effective_to,
        CASE
            WHEN LEAD(event_ts) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC) IS NULL THEN 1
            ELSE 0
        END AS is_current
    FROM filter_state_changes
)
SELECT
    account_id,
    version_seq,
    risk_band,
    balance_tier,
    monitoring_flag,
    last_txn_id,
    effective_from,
    effective_to,
    is_current
FROM build_scd2_history;
