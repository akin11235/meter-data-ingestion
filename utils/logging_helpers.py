"""
Logging and metrics helpers
Provides centralized logging for pipeline metrics and DQ events
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import lit, current_timestamp
from typing import Dict, Any, Optional
import json
import logging

logger = logging.getLogger(__name__)


def log_metric(
    spark: SparkSession,
    metric_path: str,
    metric_name: str,
    value: float,
    tags: Optional[Dict[str, Any]] = None
) -> None:
    """
    Log pipeline metric to Delta table
    
    Args:
        spark: SparkSession instance
        metric_path: Path to metrics Delta table
        metric_name: Name of metric (e.g., "intervals_parsed")
        value: Metric value
        tags: Optional dictionary of tags/metadata
    
    Example:
        >>> log_metric(spark, Paths.PIPELINE_METRICS, "intervals_parsed", 5568, 
        ...            {"layer": "silver", "run_id": "123"})
    """
    try:
        metric_df = spark.createDataFrame([
            (
                metric_name,
                float(value),
                json.dumps(tags) if tags else None,
                current_timestamp()
            )
        ], ["metric_name", "value", "tags", "timestamp"])
        
        metric_df.write.mode("append").format("delta").save(metric_path)
        
        logger.info(f"Metric logged: {metric_name}={value}")
        
    except Exception as e:
        logger.error(f"Failed to log metric: {e}")
        # Don't raise - logging failures shouldn't break pipeline


def log_dq_event(
    spark: SparkSession,
    dq_events_path: str,
    meter_id: str,
    dq_type: str,
    severity: str,
    metadata: Optional[Dict[str, Any]] = None
) -> None:
    """
    Log single DQ event
    
    Args:
        spark: SparkSession instance
        dq_events_path: Path to DQ events Delta table
        meter_id: Meter identifier
        dq_type: Type of DQ issue (e.g., "MISSING_DAILY_FILE")
        severity: CRITICAL, WARNING, or INFO
        metadata: Additional context (optional)
    
    Example:
        >>> log_dq_event(spark, Paths.DQ_EVENTS, "meter-123", 
        ...              "INCOMPLETE_INTERVAL_SET", "WARNING",
        ...              {"expected": 96, "actual": 92})
    """
    try:
        event_df = spark.createDataFrame([
            (
                meter_id,
                dq_type,
                severity,
                json.dumps(metadata) if metadata else None,
                current_timestamp()
            )
        ], ["meter_id", "dq_type", "severity", "metadata", "detected_at"])
        
        event_df.write.mode("append").format("delta").save(dq_events_path)
        
        logger.info(f"DQ event logged: {dq_type} ({severity}) for {meter_id}")
        
    except Exception as e:
        logger.error(f"Failed to log DQ event: {e}")


def log_dq_events_batch(
    dq_events_df: DataFrame,
    dq_events_path: str
) -> None:
    """
    Log batch of DQ events
    
    Args:
        dq_events_df: DataFrame with DQ events (must have required columns)
        dq_events_path: Path to DQ events Delta table
    
    Required columns:
        - meter_id
        - dq_type
        - severity
        - detected_at (optional - will be added if missing)
    """
    try:
        # Add timestamp if not present
        if "detected_at" not in dq_events_df.columns:
            dq_events_df = dq_events_df.withColumn("detected_at", current_timestamp())
        
        dq_events_df.write.mode("append").format("delta").save(dq_events_path)
        
        count = dq_events_df.count()
        logger.info(f"Logged {count} DQ events")
        
    except Exception as e:
        logger.error(f"Failed to log DQ events batch: {e}")


def log_correction_event(
    spark: SparkSession,
    correction_events_path: str,
    meter_id: str,
    date: str,
    old_value: Optional[float],
    new_value: float,
    event_type: str = "CORRECTION"
) -> None:
    """
    Log billing correction event
    
    Args:
        spark: SparkSession instance
        correction_events_path: Path to correction events Delta table
        meter_id: Meter identifier
        date: Date of correction
        old_value: Previous value (None for late arrivals)
        new_value: Updated value
        event_type: Type of correction (e.g., "LATE_DATA_CORRECTION")
    """
    try:
        event_df = spark.createDataFrame([
            (
                meter_id,
                date,
                old_value,
                new_value,
                event_type,
                current_timestamp()
            )
        ], ["meter_id", "date", "old_value", "new_value", "event_type", "emitted_at"])
        
        event_df.write.mode("append").format("delta").save(correction_events_path)
        
        logger.info(f"Correction event logged: {meter_id} on {date}")
        
    except Exception as e:
        logger.error(f"Failed to log correction event: {e}")


def get_pipeline_metrics(
    spark: SparkSession,
    metrics_path: str,
    metric_names: Optional[list] = None,
    hours_back: int = 24
) -> DataFrame:
    """
    Retrieve pipeline metrics for analysis
    
    Args:
        spark: SparkSession instance
        metrics_path: Path to metrics Delta table
        metric_names: Optional list of specific metrics to retrieve
        hours_back: Number of hours to look back (default: 24)
    
    Returns:
        DataFrame with metrics
    
    Example:
        >>> recent_metrics = get_pipeline_metrics(spark, Paths.PIPELINE_METRICS, 
        ...                                        ["intervals_parsed", "duplicates_removed"])
    """
    try:
        metrics_df = spark.read.format("delta").load(metrics_path)
        
        # Filter by time
        from pyspark.sql.functions import expr
        metrics_df = metrics_df.filter(
            col("timestamp") >= current_timestamp() - expr(f"INTERVAL {hours_back} HOURS")
        )
        
        # Filter by metric names if provided
        if metric_names:
            metrics_df = metrics_df.filter(col("metric_name").isin(metric_names))
        
        logger.info(f"Retrieved {metrics_df.count()} metrics")
        return metrics_df
        
    except Exception as e:
        logger.error(f"Failed to retrieve metrics: {e}")
        raise


def create_run_summary(
    spark: SparkSession,
    metrics_path: str,
    run_id: str
) -> Dict[str, Any]:
    """
    Create summary for a specific pipeline run
    
    Args:
        spark: SparkSession instance
        metrics_path: Path to metrics Delta table
        run_id: Run identifier (stored in tags)
    
    Returns:
        Dictionary with run summary
    """
    try:
        metrics_df = spark.read.format("delta").load(metrics_path)
        
        # Filter by run_id in tags
        run_metrics = metrics_df.filter(
            col("tags").contains(f'"run_id": "{run_id}"')
        )
        
        summary = {
            "run_id": run_id,
            "metric_count": run_metrics.count(),
            "metrics": {
                row["metric_name"]: row["value"] 
                for row in run_metrics.collect()
            }
        }
        
        logger.info(f"Run summary created for {run_id}")
        return summary
        
    except Exception as e:
        logger.error(f"Failed to create run summary: {e}")
        raise