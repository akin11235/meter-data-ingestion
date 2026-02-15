"""
Utilities package for Metergy pipeline
Provides reusable helpers for Delta, DQ, and logging operations
"""

from .delta_helpers import (
    merge_intervals,
    merge_registers,
    optimize_table,
    vacuum_table,
    get_table_history
)

from .dq_rules import (
    classify_dq_status,
    validate_interval_count,
    detect_zero_runs,
    check_reconciliation_tolerance,
    escalate_severity
)

from .logging_helpers import (
    log_metric,
    log_dq_event,
    log_correction_event,
    get_pipeline_metrics
)

__all__ = [
    # Delta helpers
    'merge_intervals',
    'merge_registers',
    'optimize_table',
    'vacuum_table',
    'get_table_history',
    # DQ rules
    'classify_dq_status',
    'validate_interval_count',
    'detect_zero_runs',
    'check_reconciliation_tolerance',
    'escalate_severity',
    # Logging helpers
    'log_metric',
    'log_dq_event',
    'log_correction_event',
    'get_pipeline_metrics'
]