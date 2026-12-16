-- Pipeline A: Card & Digital Banking Fraud Enrichment (T-SQL)
-- Sources: dataset_1.transactions, dataset_1.customers, dataset_1.merchants, dataset_1.devices
-- Target: dbo.fact_enriched_transactions

WITH agg_device_posture AS (
    SELECT
        customer_id,
        COUNT(*) AS device_count,
        MAX(CASE WHEN rooted = 'Yes' THEN 1 ELSE 0 END) AS has_rooted_device,
        SUM(CASE WHEN trusted_device = 'Yes' THEN 1 ELSE 0 END) AS trusted_device_count
    FROM dataset_1.devices
    GROUP BY customer_id
),
filter_valid_txns AS (
    SELECT
        transaction_id,
        customer_id,
        merchant_id,
        CAST([timestamp] AS DATETIME2) AS transaction_ts,
        amount,
        currency,
        payment_method,
        transaction_type,
        IP_country,
        international,
        failed_login_attempts,
        average_spending_30d,
        merchant_risk,
        fraud_probability,
        is_fraud
    FROM dataset_1.transactions
    WHERE transaction_type IN ('Purchase', 'Transfer')
      AND amount > 0
      AND CAST([timestamp] AS DATETIME2) >= CAST('2025-01-01 00:00:00' AS DATETIME2)
),
join_customer_merchant_device AS (
    SELECT
        t.transaction_id,
        t.customer_id,
        t.merchant_id,
        m.merchant_name,
        t.transaction_ts,
        t.transaction_type,
        t.amount,
        t.IP_country,
        t.international,
        t.failed_login_attempts,
        t.average_spending_30d,
        t.merchant_risk,
        t.fraud_probability,
        t.is_fraud,
        c.country AS customer_country,
        c.customer_since,
        c.loan_status,
        m.fraud_history,
        d.has_rooted_device
    FROM filter_valid_txns AS t
    LEFT JOIN dataset_1.customers AS c
        ON t.customer_id = c.customer_id
    INNER JOIN dataset_1.merchants AS m
        ON t.merchant_id = m.merchant_id
    LEFT JOIN agg_device_posture AS d
        ON t.customer_id = d.customer_id
),
derive_fraud_features AS (
    SELECT
        transaction_id,
        customer_id,
        merchant_id,
        merchant_name,
        transaction_ts,
        transaction_type,
        amount,
        ROUND(amount * (1.0 + IIF(international = 'Yes', 0.025, 0.0)), 2) AS adjusted_exposure_inr,
        ROUND(amount / NULLIF(average_spending_30d, 0.0), 4) AS spending_velocity_ratio,
        ISNULL(loan_status, 'No_Loan') AS loan_status_clean,
        DATEDIFF(DAY, CAST(customer_since AS DATE), CAST(transaction_ts AS DATE)) AS customer_tenure_days,
        CASE
            WHEN UPPER(IP_country) <> UPPER(customer_country) THEN 1
            ELSE 0
        END AS cross_border_mismatch,
        ISNULL(has_rooted_device, 0) AS has_rooted_device_flag,
        CASE
            WHEN fraud_probability >= 0.75
                 OR (fraud_history = 'Yes' AND ISNULL(has_rooted_device, 0) = 1) THEN 'CRITICAL'
            WHEN merchant_risk >= 0.50 OR failed_login_attempts >= 3 THEN 'ELEVATED'
            ELSE 'STANDARD'
        END AS composite_risk_tier,
        is_fraud
    FROM join_customer_merchant_device
)
SELECT
    transaction_id,
    customer_id,
    merchant_id,
    merchant_name,
    transaction_ts,
    transaction_type,
    amount,
    adjusted_exposure_inr,
    spending_velocity_ratio,
    loan_status_clean,
    customer_tenure_days,
    cross_border_mismatch,
    has_rooted_device_flag,
    composite_risk_tier,
    is_fraud
FROM derive_fraud_features;
