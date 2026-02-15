"""
Data Quality rules and validation functions
Centralizes DQ logic for reusability across notebooks
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, when, count, abs as sql_abs
from typing import Dict, Any, List
import json
import logging

logger = logging.getLogger(__name__)


def load_dq_thresholds(config_path: str) -> Dict[str, Any]:
    """
    Load DQ thresholds from config file
    
    Args:
        config_path: Path to dq_thresholds.json
    
    Returns:
        Dictionary of DQ thresholds
    """
    try:
        with open(config_path) as f:
            thresholds = json.load(f)
        logger.info("DQ thresholds loaded")
        return thresholds
    except Exception as e:
        logger.error(f"Failed to load DQ thresholds: {e}")
        raise


def classify_dq_status(
    df: DataFrame,
    value_col: str = "value_kw",
    zero_threshold: float = 0.01
) -> DataFrame:
    """
    Classify DQ status for each record
    
    Args:
        df: DataFrame with interval records
        value_col: Column containing measurement values
        zero_threshold: Threshold below which values are considered zero
    
    Returns:
        DataFrame with dq_status column added
    
    DQ Status Levels:
        - CRITICAL: Null or negative values
        - INFO: Zero or near-zero values
        - OK: Normal values
    """
    return df.withColumn(
        "dq_status",
        when(col(value_col).isNull(), "CRITICAL")
        .when(col(value_col) < 0, "CRITICAL")
        .when(col(value_col) < zero_threshold, "INFO")
        .otherwise("OK")
    )


def validate_interval_count(
    df: DataFrame,
    expected_count: int = 96,
    thresholds: Dict[str, int] = None
) -> DataFrame:
    """
    Validate daily interval counts and classify severity
    
    Args:
        df: DataFrame grouped by (meter_id, date) with interval_count
        expected_count: Expected intervals per day (default: 96)
        thresholds: Severity thresholds dict (critical, warning, info)
    
    Returns:
        DataFrame with completeness_severity column
    
    Example:
        >>> daily_counts = intervals.groupBy("meter_id", "date").agg(count("*").alias("interval_count"))
        >>> validated = validate_interval_count(daily_counts)
    """
    if thresholds is None:
        thresholds = {
            "critical": 85,
            "warning": 92,
            "info": 95
        }
    
    return df.withColumn(
        "completeness_severity",
        when(col("interval_count") < thresholds["critical"], "CRITICAL")
        .when(col("interval_count") < thresholds["warning"], "WARNING")
        .when(col("interval_count") < thresholds["info"], "INFO")
        .otherwise("OK")
    )


def detect_zero_runs(
    df: DataFrame,
    value_col: str = "value_kw",
    zero_threshold: float = 0.01,
    window_spec = None
) -> DataFrame:
    """
    Detect extended zero-value runs using window functions
    
    Args:
        df: DataFrame with interval records
        value_col: Column containing measurement values
        zero_threshold: Threshold for zero detection
        window_spec: Window specification (if None, creates default)
    
    Returns:
        DataFrame with is_zero, prev_zero, next_zero columns
    
    Example:
        >>> from pyspark.sql.window import Window
        >>> w = Window.partitionBy("meter_id").orderBy("interval_end_ts")
        >>> zero_analysis = detect_zero_runs(intervals, window_spec=w)
    """
    from pyspark.sql.window import Window
    from pyspark.sql.functions import lag, lead
    
    if window_spec is None:
        window_spec = Window.partitionBy("meter_id").orderBy("interval_end_ts")
    
    return (
        df
        .withColumn("is_zero", when(col(value_col) < zero_threshold, 1).otherwise(0))
        .withColumn("prev_zero", lag("is_zero", 1).over(window_spec))
        .withColumn("next_zero", lead("is_zero", 1).over(window_spec))
    )


def check_reconciliation_tolerance(
    df: DataFrame,
    interval_col: str = "interval_usage_kwh",
    register_col: str = "register_usage_kwh",
    tolerance: float = 0.01
) -> DataFrame:
    """
    Check if interval and register usage match within tolerance
    
    Args:
        df: DataFrame with both interval and register usage
        interval_col: Column with interval-based usage
        register_col: Column with register-based usage
        tolerance: Acceptable difference in kWh
    
    Returns:
        DataFrame with reconciliation_status and billing_usage_kwh columns
    
    Business Rule:
        - If difference <= tolerance: MATCHED (use either value)
        - If difference > tolerance: REGISTER_OVERRIDES (use register value)
    """
    return (
        df
        .withColumn("difference_kwh", col(interval_col) - col(register_col))
        .withColumn(
            "reconciliation_status",
            when(sql_abs(col("difference_kwh")) <= tolerance, "MATCHED")
            .otherwise("REGISTER_OVERRIDES")
        )
        .withColumn(
            "billing_usage_kwh",
            when(sql_abs(col("difference_kwh")) <= tolerance, col(register_col))
            .otherwise(col(register_col))  # Register always wins in disputes
        )
    )


def escalate_severity(
    correction_count: int,
    thresholds: Dict[str, int] = None
) -> str:
    """
    Escalate DQ severity based on correction frequency
    
    Args:
        correction_count: Number of corrections in time window
        thresholds: Dictionary with critical/warning/info thresholds
    
    Returns:
        Severity level: CRITICAL, WARNING, or INFO
    
    Example:
        >>> severity = escalate_severity(7)  # Returns "CRITICAL"
    """
    if thresholds is None:
        thresholds = {
            "critical": 5,
            "warning": 2,
            "info": 1
        }
    
    if correction_count >= thresholds["critical"]:
        return "CRITICAL"
    elif correction_count >= thresholds["warning"]:
        return "WARNING"
    else:
        return "INFO"


def generate_dq_summary(
    dq_events_df: DataFrame
) -> Dict[str, Any]:
    """
    Generate executive DQ summary from events
    
    Args:
        dq_events_df: DataFrame of DQ events
    
    Returns:
        Dictionary with summary statistics
    """
    total_events = dq_events_df.count()
    
    severity_counts = (
        dq_events_df
        .groupBy("severity")
        .count()
        .collect()
    )
    
    summary = {
        "total_events": total_events,
        "severity_breakdown": {row["severity"]: row["count"] for row in severity_counts},
        "affected_meters": dq_events_df.select("meter_id").distinct().count(),
        "unique_dq_types": dq_events_df.select("dq_type").distinct().count()
    }
    
    logger.info(f"DQ Summary: {summary}")
    return summary