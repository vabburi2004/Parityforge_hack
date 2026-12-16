"""Auto-generated PySpark migration for pipeline_c_merchant_tier_agg (ParityForge)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def _pf_round(val: float | None, scale: int = 0) -> float | None:
    """IEEE-754 exact rounding matching legacy C/DuckDB double ROUND semantics."""
    if val is None:
        return None
    return float(round(float(val), int(scale)))


def create_spark_session(app_name: str = 'pipeline_c_merchant_tier_agg') -> SparkSession:
    """Create a local-mode SparkSession for deterministic execution."""
    spark = SparkSession.builder.appName(app_name).master("local[*]").getOrCreate()
    spark.udf.register("pf_round", _pf_round, DoubleType())
    return spark


def step_join_customer_master(src_bank_txns: DataFrame, src_bank_customers: DataFrame) -> DataFrame:
    """Left join transactions to customers; unmatched customer_id (such as 0) becomes UNREGISTERED"""
    df = src_bank_txns.alias('t')
    df = df.join(src_bank_customers.alias('c'), on=F.expr('t.customer_id = c.customer_id'), how='left')
    df = df.select(
        F.expr('t.transaction_id'),
        F.expr('t.customer_id'),
        F.expr('c.customer_id').alias('matched_customer_id'),
        F.expr('t.amount'),
        F.expr('t.merchant_category'),
        F.expr('t.is_fraud'),
        F.expr('t.`year`'),
        F.expr('t.`month`')
    )
    return df


def step_derive_fee_components(join_customer_master: DataFrame) -> DataFrame:
    """Assign tiered interchange_rate by merchant_category and amount, compute rounded platform_fee, and label customer_match_status"""
    df = join_customer_master
    df = df.select(
        F.col('year'),
        F.col('month'),
        F.col('merchant_category'),
        F.expr("CASE WHEN matched_customer_id IS NULL THEN 'UNREGISTERED' ELSE 'REGISTERED' END").alias('customer_match_status'),
        F.col('amount'),
        F.col('is_fraud'),
        F.expr("CASE WHEN merchant_category = 'electronics' AND amount >= 500.0 THEN 0.0225 WHEN merchant_category = 'travel' THEN 0.0250 WHEN merchant_category IN ('fashion', 'gaming') THEN 0.0175 ELSE 0.0150 END").alias('interchange_rate'),
        F.expr("PF_ROUND(amount * CASE WHEN merchant_category = 'electronics' AND amount >= 500.0 THEN 0.0225 WHEN merchant_category = 'travel' THEN 0.0250 WHEN merchant_category IN ('fashion', 'gaming') THEN 0.0175 ELSE 0.0150 END, 2)").alias('platform_fee')
    )
    return df


def step_agg_category_monthly(derive_fee_components: DataFrame) -> DataFrame:
    """Monthly merchant category settlement with T-SQL integer-division trap for legacy fraud_rate_truncated_int_pct, exact decimal fraud_rate_exact_pct, rounded gross_volume/fees, and volume_tier rebate"""
    df = derive_fee_components
    df = df.groupBy('year', 'month', 'merchant_category', 'customer_match_status').agg(
        F.expr('COUNT(*)').alias('txn_count'),
        F.expr('SUM(CAST(is_fraud AS BIGINT))').alias('fraud_count'),
        F.expr('(SUM(CAST(is_fraud AS BIGINT)) * 100) /* INTENTIONAL T-SQL INTEGER-DIVISION TRAP: */ /* In T-SQL, BIGINT / BIGINT truncates toward zero! */ DIV NULLIF(COUNT(*), 0)').alias('fraud_rate_truncated_int_pct'),
        F.expr('PF_ROUND(CAST(SUM(CAST(is_fraud AS BIGINT)) AS DECIMAL(18, 6)) * 100.0 / NULLIF(COUNT(*), 0), 4)').alias('fraud_rate_exact_pct'),
        F.expr('PF_ROUND(SUM(amount), 2)').alias('gross_volume'),
        F.expr('PF_ROUND(SUM(platform_fee), 2)').alias('total_platform_fees'),
        F.expr("CASE WHEN SUM(amount) >= 5000000.0 THEN 'PLATINUM' WHEN SUM(amount) >= 1000000.0 THEN 'GOLD' ELSE 'SILVER' END").alias('volume_tier'),
        F.expr('PF_ROUND(SUM(platform_fee) * CASE WHEN SUM(amount) >= 5000000.0 THEN 0.15 WHEN SUM(amount) >= 1000000.0 THEN 0.08 ELSE 0.0 END, 2)').alias('tier_rebate_amt')
    )
    return df


def run_pipeline(spark: SparkSession, sources: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """Execute all pipeline steps in topological order and return target DataFrames."""
    src_bank_txns = sources['src_bank_txns']
    src_bank_customers = sources['src_bank_customers']
    join_customer_master = step_join_customer_master(src_bank_txns, src_bank_customers)
    derive_fee_components = step_derive_fee_components(join_customer_master)
    agg_category_monthly = step_agg_category_monthly(derive_fee_components)
    return {'agg_merchant_monthly_settlement': agg_category_monthly}
