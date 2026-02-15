"""
Usage Examples:

# Delta helpers
from utils.delta_helpers import merge_intervals, optimize_table
merge_intervals(spark, Paths.SILVER_INTERVALS, late_data)
optimize_table(spark, Paths.SILVER_INTERVALS, ["meter_id"])

# DQ rules
from utils.dq_rules import classify_dq_status, validate_interval_count
intervals_with_dq = classify_dq_status(intervals_df)
validated = validate_interval_count(daily_counts, expected_count=96)

# Logging
from utils.logging_helpers import log_metric, log_dq_event
log_metric(spark, Paths.PIPELINE_METRICS, "intervals_parsed", 5568, {"layer": "silver"})
log_dq_event(spark, Paths.DQ_EVENTS, "meter-123", "INCOMPLETE_INTERVAL_SET", "WARNING")

==============================================================================
"""