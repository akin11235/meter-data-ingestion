"""
Centralized path configuration for all environments
Modify ENV variable to switch between dev/staging/prod
"""
# BASE_VOLUME = "/Volumes/workspace/default/metergy-case-v1"

# BRONZE_PATH = f"{BASE_VOLUME}/bronze/"
# SILVER_INTERVALS_PATH = f"{BASE_VOLUME}/silver/intervals/"
# GOLD_DAILY_PATH = f"{BASE_VOLUME}/gold/daily_usage/"
# EVENTS_PATH = f"{BASE_VOLUME}/events/corrections/"


class Paths:
    # Environment selector
    ENV = "dev"  # Options: "dev", "staging", "prod"
    
    # Base paths
    BASE = f"/Volumes/workspace/default/metergy-case-v1/{ENV}"
    
    # Bronze layer (raw data)
    BRONZE_ROOT = f"{BASE}/bronze"
    
    # Silver layer (validated data)
    SILVER_ROOT = f"{BASE}/silver"
    SILVER_INTERVALS = f"{SILVER_ROOT}/intervals"
    SILVER_REGISTERS = f"{SILVER_ROOT}/registers"
    
    # Gold layer (aggregated data)
    GOLD_ROOT = f"{BASE}/gold"
    GOLD_DAILY = f"{GOLD_ROOT}/daily_usage"
    GOLD_MONTHLY = f"{GOLD_ROOT}/monthly_usage"
    
    # Data Quality
    DQ_ROOT = f"{BASE}/dq"
    DQ_EVENTS = f"{DQ_ROOT}/events"
    DQ_ESCALATIONS = f"{DQ_ROOT}/escalations"
    DQ_SUMMARY = f"{DQ_ROOT}/summary"
    
    # Events
    EVENTS_ROOT = f"{BASE}/events"
    CORRECTION_EVENTS = f"{EVENTS_ROOT}/corrections"
    BILLING_EVENTS = f"{EVENTS_ROOT}/billing"
    
    # Monitoring
    METRICS_ROOT = f"{BASE}/metrics"
    PIPELINE_METRICS = f"{METRICS_ROOT}/pipeline"
    
    @classmethod
    def get_bronze_partition_path(cls, meter_head_id: str, date: str) -> str:
        """Generate Bronze partition path"""
        return f"{cls.BRONZE_ROOT}/meter_head={meter_head_id}/date={date}"
    
    @classmethod
    def list_all_paths(cls) -> dict:
        """Return all configured paths for validation"""
        return {
            "environment": cls.ENV,
            "bronze": cls.BRONZE_ROOT,
            "silver_intervals": cls.SILVER_INTERVALS,
            "silver_registers": cls.SILVER_REGISTERS,
            "gold_daily": cls.GOLD_DAILY,
            "dq_events": cls.DQ_EVENTS,
            "correction_events": cls.CORRECTION_EVENTS,
            "pipeline_metrics": cls.PIPELINE_METRICS
        }

