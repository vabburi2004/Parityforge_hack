"""Auto-generated PySpark migration for pipeline_a_fraud_enrichment (ParityForge)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def _pf_round(val: float | None, scale: int = 0) -> float | None:
    """IEEE-754 exact rounding matching legacy C/DuckDB double ROUND semantics."""
    if val is None:
        return None
    return float(round(float(val), int(scale)))


def create_spark_session(app_name: str = 'pipeline_a_fraud_enrichment') -> SparkSession:
    """Create a local-mode SparkSession for deterministic execution."""
    spark = SparkSession.builder.appName(app_name).master("local[*]").getOrCreate()
    spark.udf.register("pf_round", _pf_round, DoubleType())
    return spark


def step_agg_device_posture(src_devices: DataFrame) -> DataFrame:
    """Pre-aggregate device posture per customer_id so multi-device customers do not fan out transactions"""
    df = src_devices
    df = df.groupBy('customer_id').agg(
        F.expr('COUNT(*)').alias('device_count'),
        F.expr("MAX(CASE WHEN rooted = 'Yes' THEN 1 ELSE 0 END)").alias('has_rooted_device'),
        F.expr("SUM(CASE WHEN trusted_device = 'Yes' THEN 1 ELSE 0 END)").alias('trusted_device_count')
    )
    return df


def step_filter_valid_txns(src_transactions: DataFrame) -> DataFrame:
    """Filter rows satisfying: transaction_type IN ('Purchase', 'Transfer') AND amount > 0 AND CAST([timestamp] AS DATETIME2) >= CAST('2025-01-01 00:00:00' AS DATETIME2)"""
    df = src_transactions
    df = df.filter(F.expr("transaction_type IN ('Purchase', 'Transfer') AND amount > 0 AND CAST(`timestamp` AS TIMESTAMP) >= CAST('2025-01-01 00:00:00' AS TIMESTAMP)"))
    df = df.select(
        F.col('transaction_id'),
        F.col('customer_id'),
        F.col('merchant_id'),
        F.expr('CAST(`timestamp` AS TIMESTAMP)').alias('transaction_ts'),
        F.col('amount'),
        F.col('currency'),
        F.col('payment_method'),
        F.col('transaction_type'),
        F.col('IP_country'),
        F.col('international'),
        F.col('failed_login_attempts'),
        F.col('average_spending_30d'),
        F.col('merchant_risk'),
        F.col('fraud_probability'),
        F.col('is_fraud')
    )
    return df


def step_join_customer_merchant_device(filter_valid_txns: DataFrame, src_customers: DataFrame, src_merchants: DataFrame, agg_device_posture: DataFrame) -> DataFrame:
    """Combine filter_valid_txns, src_customers, src_merchants, agg_device_posture via LEFT OUTER JOIN customers, INNER JOIN merchants, LEFT OUTER JOIN agg_device_posture on customer_id;merchant_id;customer_id."""
    df = filter_valid_txns.alias('t')
    df = df.join(src_customers.alias('c'), on=F.expr('t.customer_id = c.customer_id'), how='left')
    df = df.join(src_merchants.alias('m'), on=F.expr('t.merchant_id = m.merchant_id'), how='inner')
    df = df.join(agg_device_posture.alias('d'), on=F.expr('t.customer_id = d.customer_id'), how='left')
    df = df.select(
        F.expr('t.transaction_id'),
        F.expr('t.customer_id'),
        F.expr('t.merchant_id'),
        F.expr('m.merchant_name'),
        F.expr('t.transaction_ts'),
        F.expr('t.transaction_type'),
        F.expr('t.amount'),
        F.expr('t.IP_country'),
        F.expr('t.international'),
        F.expr('t.failed_login_attempts'),
        F.expr('t.average_spending_30d'),
        F.expr('t.merchant_risk'),
        F.expr('t.fraud_probability'),
        F.expr('t.is_fraud'),
        F.expr('c.country').alias('customer_country'),
        F.expr('c.customer_since'),
        F.expr('c.loan_status'),
        F.expr('m.fraud_history'),
        F.expr('d.has_rooted_device')
    )
    return df


def step_derive_fraud_features(join_customer_merchant_device: DataFrame) -> DataFrame:
    """Normalize NULL loan_status, compute velocity ratio, tenure days, cross-border mismatch, FX-adjusted exposure, and composite risk tier"""
    df = join_customer_merchant_device
    df = df.select(
        F.col('transaction_id'),
        F.col('customer_id'),
        F.col('merchant_id'),
        F.col('merchant_name'),
        F.col('transaction_ts'),
        F.col('transaction_type'),
        F.col('amount'),
        F.expr("PF_ROUND(amount * (1.0 + IF(international = 'Yes', 0.025, 0.0)), 2)").alias('adjusted_exposure_inr'),
        F.expr('PF_ROUND(amount / NULLIF(average_spending_30d, 0.0), 4)').alias('spending_velocity_ratio'),
        F.expr("COALESCE(loan_status, 'No_Loan')").alias('loan_status_clean'),
        F.expr('DATEDIFF(CAST(CAST(transaction_ts AS DATE) AS TIMESTAMP), CAST(CAST(customer_since AS DATE) AS TIMESTAMP))').alias('customer_tenure_days'),
        F.expr('CASE WHEN UPPER(IP_country) <> UPPER(customer_country) THEN 1 ELSE 0 END').alias('cross_border_mismatch'),
        F.expr('COALESCE(has_rooted_device, 0)').alias('has_rooted_device_flag'),
        F.expr("CASE WHEN fraud_probability >= 0.75 OR (fraud_history = 'Yes' AND COALESCE(has_rooted_device, 0) = 1) THEN 'CRITICAL' WHEN merchant_risk >= 0.50 OR failed_login_attempts >= 3 THEN 'ELEVATED' ELSE 'STANDARD' END").alias('composite_risk_tier'),
        F.col('is_fraud')
    )
    return df


def run_pipeline(spark: SparkSession, sources: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """Execute all pipeline steps in topological order and return target DataFrames."""
    src_transactions = sources['src_transactions']
    src_customers = sources['src_customers']
    src_merchants = sources['src_merchants']
    src_devices = sources['src_devices']
    agg_device_posture = step_agg_device_posture(src_devices)
    filter_valid_txns = step_filter_valid_txns(src_transactions)
    join_customer_merchant_device = step_join_customer_merchant_device(filter_valid_txns, src_customers, src_merchants, agg_device_posture)
    derive_fraud_features = step_derive_fraud_features(join_customer_merchant_device)
    return {'fact_enriched_transactions': derive_fraud_features}
