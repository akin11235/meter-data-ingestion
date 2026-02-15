# Metergy Databricks Workflows

## Overview

This project uses 3 Databricks Workflows for orchestration:

1. **daily_ingestion** - Main ETL pipeline (runs daily at 1:00 AM)
2. **late_data_replay** - Handle late arrivals (manual/event-triggered)
3. **dq_monitoring** - DQ dashboard (runs daily at 2:00 AM)

---

## 1. Daily Ingestion Workflow

**Schedule:** Daily at 1:00 AM EST  
**SLA:** Complete by 2:00 AM  
**Cluster:** Autoscaling 2-8 workers

### Task Flow
```
setup_environment
    ↓
bronze_exploration
    ↓
missing_file_detection
    ↓
┌─────────────────┴─────────────────┐
↓                                   ↓
parse_intervals             parse_registers
↓                                   ↓
deduplication                       │
↓                                   │
completeness_checks                 │
↓                                   │
write_silver                        │
↓                                   │
zero_value_detection                │
↓                                   │
dq_classification                   │
↓                                   │
gold_aggregation ←──────────────────┘
↓
register_validation
↓
billing_reconciliation
↓
dq_summary_report
↓
alerting
```

### Retry Policy
- **Parsing (2 retries)**: Handles transient schema issues
- **DQ/Aggregation (1 retry)**: Computation errors
- **Monitoring (0 retries)**: Should not block pipeline

### Failure Handling
- Critical DQ issues → Block billing, alert ops
- Missing files → Log event, continue processing
- Parse failures → Retry up to 2 times, then fail

---

## 2. Late Data Replay Workflow

**Trigger:** Manual or event-driven  
**Purpose:** Process files arriving within T+2 window  
**Cluster:** Fixed 2 workers

### Task Flow
```
setup_environment
    ↓
detect_late_data
    ↓
merge_to_silver (MERGE operation)
    ↓
identify_impacted_partitions
    ↓
recompute_gold (selective)
    ↓
dq_escalation
```

### Key Differences from Daily Ingestion
- Uses **MERGE** instead of overwrite
- Reprocesses **only impacted date partitions**
- Emits **correction events** for downstream systems
- Triggers **DQ escalation** logic

### When to Run
- Late file detected (T+0 to T+2)
- Corrected data received
- Manual reprocessing requested

---

## 3. DQ Monitoring Workflow

**Schedule:** Daily at 2:00 AM EST (after ingestion)  
**Purpose:** Generate DQ reports and alerts  
**Cluster:** Small (1 worker)

### Task Flow
```
setup_environment
    ↓
┌───────────────┴────────────────┐
↓                                ↓
dq_summary_report      pipeline_metrics
└───────────────┬────────────────┘
                ↓
            alerting
```

### Alerts
- **Critical DQ** → Email + Slack, block billing
- **Warning DQ** → Email only
- **Missing files** → Ops team notification

---

## Import to Databricks

### Method 1: UI Import
1. Go to **Workflows** in Databricks
2. Click **Create Job**
3. Click **Import from JSON**
4. Paste contents of JSON file
5. Update `<your-username>` placeholders
6. Click **Create**

### Method 2: Databricks CLI
```bash
databricks jobs create --json-file workflows/daily_ingestion.json
databricks jobs create --json-file workflows/late_data_replay.json
databricks jobs create --json-file workflows/dq_monitoring.json
```

### Method 3: Databricks API
```python
import requests

headers = {
    "Authorization": f"Bearer {DATABRICKS_TOKEN}",
    "Content-Type": "application/json"
}

with open("workflows/daily_ingestion.json") as f:
    workflow_json = f.read()

response = requests.post(
    f"{DATABRICKS_HOST}/api/2.1/jobs/create",
    headers=headers,
    data=workflow_json
)
```

---

## Customization

### Update Paths
Replace `<your-username>` with your Databricks username in all `notebook_path` fields.

### Adjust Cluster Size
Modify `num_workers` in `job_clusters` section:
```json
"num_workers": 4,  // Increase for larger datasets
```

### Change Schedule
Modify `quartz_cron_expression`:
```json
"quartz_cron_expression": "0 30 0 * * ?",  // 12:30 AM daily
```

### Add Email Recipients
Update `email_notifications`:
```json
"on_failure": ["team@company.com", "ops@company.com"],
"on_success": ["team@company.com"]
```

---

## Monitoring

### View Run History
1. Workflows → Select job
2. Click **Runs** tab
3. View execution graph and logs

### Key Metrics to Watch
- **Duration**: Should complete in < 60 min
- **Failure rate**: Should be < 5%
- **DQ critical count**: Should be 0
- **Billing readiness**: Should be "READY"

---

## Troubleshooting

### Common Issues

**Issue**: Notebook not found  
**Solution**: Verify `notebook_path` includes correct username

**Issue**: Cluster start timeout  
**Solution**: Increase `timeout_seconds` or use smaller cluster

**Issue**: Task fails with "Table not found"  
**Solution**: Ensure setup_environment runs successfully

**Issue**: Late data workflow finds no new data  
**Solution**: Verify late file uploaded to Bronze

---

## Best Practices

1. **Test in dev first**: Import to dev environment before prod
2. **Monitor SLA**: Set up alerts if pipeline exceeds 1 hour
3. **Review DQ daily**: Check DQ summary report each morning
4. **Document changes**: Update README when modifying workflows
5. **Use run parameters**: Pass dates as parameters for flexibility

---

## Architecture Diagram

```
┌─────────────────────────────────────────────────────────┐
│                   IoT Devices                           │
│                        ↓                                │
│                  Azure IoT Hub                          │
│                        ↓                                │
│                    Event Hub                            │
│                        ↓                                │
│                 ADLS Gen2 (Bronze)                      │
└─────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────┐
│           DAILY INGESTION WORKFLOW (1:00 AM)            │
│  Bronze → Silver → Gold → DQ → Reconciliation           │
└─────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────┐
│         DQ MONITORING WORKFLOW (2:00 AM)                │
│  DQ Summary → Pipeline Metrics → Alerting               │
└─────────────────────────────────────────────────────────┘
                         ↓
┌─────────────────────────────────────────────────────────┐
│    LATE DATA REPLAY WORKFLOW (Event-Triggered)          │
│  Detect → MERGE → Identify → Recompute → Escalate       │
└─────────────────────────────────────────────────────────┘
                         ↓
                 Billing System
```                 