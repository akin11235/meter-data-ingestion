"""
Delta Lake helper functions for common operations
Provides reusable MERGE, optimization, and time travel utilities
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from typing import Optional, List, Dict
import logging

logger = logging.getLogger(__name__)


def merge_intervals(
    spark: SparkSession,
    target_path: str,
    source_df: DataFrame,
    merge_keys: List[str] = ["meter_id", "interval_end_ts"]
) -> Dict[str, int]:
    """
    Merge interval records into Silver table using Delta MERGE
    
    Args:
        spark: SparkSession instance
        target_path: Path to target Delta table
        source_df: Source DataFrame with new/updated intervals
        merge_keys: Columns to match on (default: meter_id + interval_end_ts)
    
    Returns:
        Dictionary with merge statistics (matched, inserted, etc.)
    
    Example:
        >>> stats = merge_intervals(spark, Paths.SILVER_INTERVALS, late_intervals)
        >>> print(f"Inserted: {stats['num_inserted_rows']}")
    """
    try:
        target_table = DeltaTable.forPath(spark, target_path)
        
        # Build merge condition
        merge_condition = " AND ".join([
            f"target.{key} = source.{key}" for key in merge_keys
        ])
        
        # Execute MERGE
        merge_result = (
            target_table.alias("target")
            .merge(source_df.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        
        logger.info(f"Merge completed on {target_path}")
        return {
            "target_path": target_path,
            "merge_keys": merge_keys,
            "status": "success"
        }
        
    except Exception as e:
        logger.error(f"Merge failed: {e}")
        raise


def merge_registers(
    spark: SparkSession,
    target_path: str,
    source_df: DataFrame,
    merge_keys: List[str] = ["meter_id", "register_ts"]
) -> Dict[str, int]:
    """
    Merge register records into Silver table
    
    Args:
        spark: SparkSession instance
        target_path: Path to target Delta table
        source_df: Source DataFrame with register readings
        merge_keys: Columns to match on (default: meter_id + register_ts)
    
    Returns:
        Dictionary with merge statistics
    """
    return merge_intervals(spark, target_path, source_df, merge_keys)


def optimize_table(
    spark: SparkSession,
    table_path: str,
    zorder_columns: Optional[List[str]] = None
) -> None:
    """
    Optimize Delta table with optional Z-ordering
    
    Args:
        spark: SparkSession instance
        table_path: Path to Delta table
        zorder_columns: Columns to Z-order by (optional)
    
    Example:
        >>> optimize_table(spark, Paths.SILVER_INTERVALS, ["meter_id"])
    """
    try:
        delta_table = DeltaTable.forPath(spark, table_path)
        
        if zorder_columns:
            delta_table.optimize().executeZOrderBy(zorder_columns)
            logger.info(f"Optimized {table_path} with Z-order: {zorder_columns}")
        else:
            delta_table.optimize().executeCompaction()
            logger.info(f"Optimized {table_path}")
            
    except Exception as e:
        logger.error(f"Optimization failed: {e}")
        raise


def vacuum_table(
    spark: SparkSession,
    table_path: str,
    retention_hours: int = 168  # 7 days default
) -> None:
    """
    Vacuum Delta table to remove old files
    
    Args:
        spark: SparkSession instance
        table_path: Path to Delta table
        retention_hours: Retention period in hours (default: 168 = 7 days)
    
    Warning:
        Files older than retention period will be permanently deleted
    """
    try:
        delta_table = DeltaTable.forPath(spark, table_path)
        delta_table.vacuum(retention_hours)
        
        logger.info(f"Vacuumed {table_path} with {retention_hours}h retention")
        
    except Exception as e:
        logger.error(f"Vacuum failed: {e}")
        raise


def get_table_history(
    spark: SparkSession,
    table_path: str,
    limit: int = 20
) -> DataFrame:
    """
    Get Delta table history (time travel)
    
    Args:
        spark: SparkSession instance
        table_path: Path to Delta table
        limit: Number of versions to retrieve
    
    Returns:
        DataFrame with table history
    
    Example:
        >>> history = get_table_history(spark, Paths.GOLD_DAILY)
        >>> history.select("version", "timestamp", "operation").show()
    """
    try:
        delta_table = DeltaTable.forPath(spark, table_path)
        history = delta_table.history(limit)
        
        logger.info(f"Retrieved {limit} versions from {table_path}")
        return history
        
    except Exception as e:
        logger.error(f"History retrieval failed: {e}")
        raise


def read_at_version(
    spark: SparkSession,
    table_path: str,
    version: int
) -> DataFrame:
    """
    Read Delta table at specific version (time travel)
    
    Args:
        spark: SparkSession instance
        table_path: Path to Delta table
        version: Version number to read
    
    Returns:
        DataFrame at specified version
    
    Example:
        >>> old_gold = read_at_version(spark, Paths.GOLD_DAILY, 0)
        >>> current_gold = spark.read.format("delta").load(Paths.GOLD_DAILY)
        >>> corrections = current_gold.join(old_gold, ...).filter(...)
    """
    try:
        df = spark.read.format("delta").option("versionAsOf", version).load(table_path)
        logger.info(f"Read {table_path} at version {version}")
        return df
        
    except Exception as e:
        logger.error(f"Version read failed: {e}")
        raise


def restore_to_version(
    spark: SparkSession,
    table_path: str,
    version: int
) -> None:
    """
    Restore Delta table to previous version
    
    Args:
        spark: SparkSession instance
        table_path: Path to Delta table
        version: Version number to restore to
    
    Warning:
        This operation modifies the table
    """
    try:
        delta_table = DeltaTable.forPath(spark, table_path)
        delta_table.restoreToVersion(version)
        
        logger.warning(f"Restored {table_path} to version {version}")
        
    except Exception as e:
        logger.error(f"Restore failed: {e}")
        raise
