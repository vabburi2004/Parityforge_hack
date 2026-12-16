"""Auto-generated PySpark migration for pipeline_b_account_risk_scd2 (ParityForge)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def _pf_round(val: float | None, scale: int = 0) -> float | None:
    """IEEE-754 exact rounding matching legacy C/DuckDB double ROUND semantics."""
    if val is None:
        return None
    return float(round(float(val), int(scale)))


def create_spark_session(app_name: str = 'pipeline_b_account_risk_scd2') -> SparkSession:
    """Create a local-mode SparkSession for deterministic execution."""
    spark = SparkSession.builder.appName(app_name).master("local[*]").getOrCreate()
    spark.udf.register("pf_round", _pf_round, DoubleType())
    return spark


def step_derive_risk_state(src_financial_txns: DataFrame) -> DataFrame:
    """Classify sender account risk_band, balance_tier, and AML monitoring_flag per transfer event"""
    df = src_financial_txns
    df = df.select(
        F.expr('Sender_Account_ID').alias('account_id'),
        F.expr('Transaction_ID').alias('last_txn_id'),
        F.expr('CAST(Transaction_Timestamp AS TIMESTAMP)').alias('event_ts'),
        F.expr("CASE WHEN Sender_Account_Risk_Score >= 50.0 OR IP_Risk_Score >= 70.0 THEN 'HIGH' WHEN Sender_Account_Risk_Score >= 25.0 THEN 'MEDIUM' ELSE 'LOW' END").alias('risk_band'),
        F.expr("CASE WHEN Balance_After >= 100000.0 THEN 'WHALE' WHEN Balance_After >= 10000.0 THEN 'CORE' ELSE 'LOW_BAL' END").alias('balance_tier'),
        F.expr("CASE WHEN Cross_Region_Flag = 1 AND Rapid_Transfer_Flag = 1 THEN 'ENHANCED_AML' ELSE 'STANDARD' END").alias('monitoring_flag')
    )
    return df


def step_filter_state_changes(derive_risk_state: DataFrame) -> DataFrame:
    """Collapse consecutive unchanged (risk_band, balance_tier, monitoring_flag) states ordered by (event_ts, Transaction_ID)"""
    # Helper CTE: lagged_states
    df = derive_risk_state
    df = df.select(
        F.col('account_id'),
        F.col('last_txn_id'),
        F.col('event_ts'),
        F.col('risk_band'),
        F.col('balance_tier'),
        F.col('monitoring_flag'),
        F.expr('LAG(risk_band) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC)').alias('prev_risk_band'),
        F.expr('LAG(balance_tier) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC)').alias('prev_balance_tier'),
        F.expr('LAG(monitoring_flag) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC)').alias('prev_monitoring_flag')
    )
    lagged_states = df
    df = lagged_states
    df = df.filter(F.expr('prev_risk_band IS NULL OR risk_band <> prev_risk_band OR balance_tier <> prev_balance_tier OR monitoring_flag <> prev_monitoring_flag'))
    df = df.select(
        F.col('account_id'),
        F.col('last_txn_id'),
        F.col('event_ts'),
        F.col('risk_band'),
        F.col('balance_tier'),
        F.col('monitoring_flag')
    )
    return df


def step_build_scd2_history(filter_state_changes: DataFrame) -> DataFrame:
    """Compute SCD Type 2 effective_from, effective_to (next event minus 1s or 9999-12-31 23:59:59), and is_current flag"""
    df = filter_state_changes
    df = df.select(
        F.col('account_id'),
        F.expr('ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC)').alias('version_seq'),
        F.col('risk_band'),
        F.col('balance_tier'),
        F.col('monitoring_flag'),
        F.col('last_txn_id'),
        F.expr('event_ts').alias('effective_from'),
        F.expr("COALESCE(TIMESTAMPADD(SECOND, -1, LEAD(event_ts) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC)), CAST('9999-12-31 23:59:59' AS TIMESTAMP))").alias('effective_to'),
        F.expr('CASE WHEN LEAD(event_ts) OVER (PARTITION BY account_id ORDER BY event_ts ASC, last_txn_id ASC) IS NULL THEN 1 ELSE 0 END').alias('is_current')
    )
    return df


def run_pipeline(spark: SparkSession, sources: dict[str, DataFrame]) -> dict[str, DataFrame]:
    """Execute all pipeline steps in topological order and return target DataFrames."""
    src_financial_txns = sources['src_financial_txns']
    derive_risk_state = step_derive_risk_state(src_financial_txns)
    filter_state_changes = step_filter_state_changes(derive_risk_state)
    build_scd2_history = step_build_scd2_history(filter_state_changes)
    return {'dim_account_risk_scd2': build_scd2_history}
