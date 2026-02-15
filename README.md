README

This project simulates a production-grade meter data ingestion
pipeline using Databricks Lakehouse architecture.

Key features:
- Bronze → Silver → Gold layering
- Idempotent Delta MERGE logic
- Late and corrected data replay
- Data quality severity escalation
- Register-based reconciliation

Designed to mirror real-world utility billing systems.

## Workspace Layout
```
/Workspace
└── /Users
    └── /akin.oladunmoye@databricks.com
        └── /metergy-meter-ingestion
            ├── notebooks/
            ├── workflows/
            ├── config/
            └── README
```

## Notebooks Folder (Core Logic)

“Notebooks are grouped by responsibility, not by environment.”
Note on numbering:
Notebook numbers reflect logical stages, not strict execution order.
Some numbers are intentionally unused to allow future insertion
of control or validation steps without renaming existing notebooks.

```
/Workspace
└── /Users
    └── /akin.oladunmoye@databricks.com
        └── metergy-meter-ingestion/
            ├── notebooks/
            │   ├── 00_project_context/
            │   │   └── 00_overview_and_assumptions.ipynb
            │   │
            │   ├── bronze/
            │   │   └── 01_bronze_exploration.ipynb
            │   │
            │   ├── silver/
            │   │   ├── 02_parse_bronze_to_silver.ipynb
            │   │   ├── 03_silver_dedup_and_completeness.ipynb
            │   │   ├── 04_zero_value_analysis.ipynb
            │   │   └── 05_dq_classification.ipynb
            │   │
            │   ├── replay/
            │   │   ├── 07_simulate_late_arrival.ipynb
            │   │   ├── 08_merge_late_data_to_silver.ipynb
            │   │   └── 09_identify_impacted_partitions.ipynb
            │   │
            │   ├── gold/
            │   │   ├── 10_recompute_gold_partitions.ipynb
            │   │   └── 11_emit_correction_events.ipynb
            │   │
            │   ├── monitoring/
            │   │   └── 12_dq_escalation_logic.ipynb
            │   │
            │   └── reconciliation/
            │       └── 14_register_reconciliation.ipynb
            │
            ├── workflows/
            │   └── metergy_daily_pipeline.json
            │
            ├── config/
            │   ├── dq_rules.yml
            │   ├── schemas.json
            │   └── env_dev.yml
            │
            └── README.md

```

Why this structure is strong
| Folder        | Responsibility             |
| ------------- | -------------------------- |
| `bronze/`     | Observability only         |
| `silver/`     | Parsing, normalization, DQ |
| `gold/`       | Business-ready aggregates  |
| `monitoring/` | Operational intelligence   |
| `replay/`     | Late & corrected data      |
| `00_*`        | Shared assumptions         |


## Data Layout (DBFS / ADLS-Equivalent)
```
dbfs:/metergy/
├── bronze/
│   └── meter_head=B-2224220025/
│       └── date=2025-06-01/
│           └── payload.json
│       └── date=2025-06-02/
│           └── payload.json
│       └── date=2025-06-29/
│           └── payload.json
│       # 2025-06-07 missing
│
├── silver/
│   ├── intervals/
│   ├── registers/
│   └── dq_logs/
│
├── gold/
│   └── daily_usage/
│
├── events/
│   └── corrections/
│
└── monitoring/
    └── dq_escalations/
```

Config Folde

```
config/
├── paths.py
├── dq_thresholds.json
└── workflow_params.json

```

## Workflow Folder (Orchestration Definition)
```
workflows/
└── metergy_daily_ingestion.md

```
This document describes:

Task order

Parameters

Retry logic

SLA

Late-data behavior


### Databricks Workflow Tasks (Mapped Explicitly)
| Workflow Task           | Notebook                           |
| ----------------------- | ---------------------------------- |
| Bronze exploration      | `01_bronze_exploration`            |
| Parse & validate        | `02_parse_bronze_to_silver`        |
| Dedup & completeness    | `03_silver_dedup_and_completeness` |
| Zero analysis           | `04_zero_value_analysis`           |
| DQ classification       | `05_dq_classification`             |
| Late arrival simulation | `07_simulate_late_arrival`         |
| Silver merge            | `08_merge_late_data_to_silver`     |
| Impact detection        | `09_identify_impacted_partitions`  |
| Gold recompute          | `10_recompute_gold_partitions`     |
| Emit corrections        | `11_emit_correction_events`        |
| Escalation              | `12_dq_escalation_logic`           |
| Register reconciliation | `14_register_reconciliation`       |


📌 Interview line

“Tasks are retried independently; logic is not duplicated.”

### Parameters Used Across Notebooks
```
dbutils.widgets.text("run_date", "")
dbutils.widgets.text("late_window_days", "2")
dbutils.widgets.text("meter_head_id", "")
```
📌 Interview line

“We process on logical time, not system time.”

payload structure
```
{
  "meter_head_id": "...",
  "meter_points": [
    {
      "meter_id": "...",
      "interval_records": [
        { "interval_end_ts": "...", "value": 1.23 }
      ],
      "register_records": [...]
    }
  ]
}

```

