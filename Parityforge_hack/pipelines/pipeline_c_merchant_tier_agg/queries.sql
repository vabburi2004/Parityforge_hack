-- Pipeline C: Retail Banking Merchant Tiered Fee & Fraud Settlement (T-SQL)
-- Sources: dataset_2.transactions, dataset_2.customers
-- Target: dbo.agg_merchant_monthly_settlement

WITH join_customer_master AS (
    SELECT
        t.transaction_id,
        t.customer_id,
        c.customer_id AS matched_customer_id,
        t.amount,
        t.merchant_category,
        t.is_fraud,
        t.[year],
        t.[month]
    FROM dataset_2.transactions AS t
    LEFT JOIN dataset_2.customers AS c
        ON t.customer_id = c.customer_id
),
derive_fee_components AS (
    SELECT
        [year],
        [month],
        merchant_category,
        CASE
            WHEN matched_customer_id IS NULL THEN 'UNREGISTERED'
            ELSE 'REGISTERED'
        END AS customer_match_status,
        amount,
        is_fraud,
        CASE
            WHEN merchant_category = 'electronics' AND amount >= 500.0 THEN 0.0225
            WHEN merchant_category = 'travel' THEN 0.0250
            WHEN merchant_category IN ('fashion', 'gaming') THEN 0.0175
            ELSE 0.0150
        END AS interchange_rate,
        ROUND(
            amount * CASE
                WHEN merchant_category = 'electronics' AND amount >= 500.0 THEN 0.0225
                WHEN merchant_category = 'travel' THEN 0.0250
                WHEN merchant_category IN ('fashion', 'gaming') THEN 0.0175
                ELSE 0.0150
            END,
            2
        ) AS platform_fee
    FROM join_customer_master
),
agg_category_monthly AS (
    SELECT
        [year],
        [month],
        merchant_category,
        customer_match_status,
        COUNT(*) AS txn_count,
        SUM(CAST(is_fraud AS BIGINT)) AS fraud_count,
        -- INTENTIONAL T-SQL INTEGER-DIVISION TRAP:
        -- In T-SQL, BIGINT / BIGINT truncates toward zero!
        (SUM(CAST(is_fraud AS BIGINT)) * 100) / NULLIF(COUNT(*), 0) AS fraud_rate_truncated_int_pct,
        ROUND(
            CAST(SUM(CAST(is_fraud AS BIGINT)) AS DECIMAL(18, 6)) * 100.0 / NULLIF(COUNT(*), 0),
            4
        ) AS fraud_rate_exact_pct,
        ROUND(SUM(amount), 2) AS gross_volume,
        ROUND(SUM(platform_fee), 2) AS total_platform_fees,
        CASE
            WHEN SUM(amount) >= 5000000.0 THEN 'PLATINUM'
            WHEN SUM(amount) >= 1000000.0 THEN 'GOLD'
            ELSE 'SILVER'
        END AS volume_tier,
        ROUND(
            SUM(platform_fee) * CASE
                WHEN SUM(amount) >= 5000000.0 THEN 0.15
                WHEN SUM(amount) >= 1000000.0 THEN 0.08
                ELSE 0.0
            END,
            2
        ) AS tier_rebate_amt
    FROM derive_fee_components
    GROUP BY
        [year],
        [month],
        merchant_category,
        customer_match_status
)
SELECT
    [year],
    [month],
    merchant_category,
    customer_match_status,
    txn_count,
    fraud_count,
    fraud_rate_truncated_int_pct,
    fraud_rate_exact_pct,
    gross_volume,
    total_platform_fees,
    volume_tier,
    tier_rebate_amt
FROM agg_category_monthly;
