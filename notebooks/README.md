Sample JSON: What This JSON Is:

- **Meter head**: mdm_id = B-2224220025
- **N meter_points**
- **Measurement date**: utc_date = 2025-06-12
- **File arrival date**: (implicit from filename / ingestion_ts) 
    - example: /Volumes/workspace/default/metergy-case-v1/bronze/meter_head=B-2224220025/date=20250612/payload.json

**⚠️ Critical insight**
- File arrival date ≠ measurement date
- This enables late data, replay, and corrections

**Each meter point has:**
- interval_records (15-min kW)
- register_records (daily accum / demand)

This naturally creates **two Silver fact tables**:

| Table              | Grain                         |
| ------------------ | ----------------------------- |
| `silver_intervals` | meter_id × interval timestamp |
| `silver_registers` | meter_id × register timestamp |

```
{
  "utc_doy": 163,
  "utc_date": "2025-06-12",
  "mdm_id": "B-2224220025",
  "meter_points": [
    {
      "meter_id": "50b3b77c-c662-4dfb-9703-37a891e7a528",
      "interval_records": [
        {
          "timestamp": "2025-06-12T00:15:00+00:00",
          "measurement": 0.05621875450015068,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Intervals",
            "TOU": "0",
            "Unit": "kW"
          }
        },
        {
          "timestamp": "2025-06-12T00:30:00+00:00",
          "measurement": 0.045625001192092896,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Intervals",
            "TOU": "0",
            "Unit": "kW"
          }
        },
        {
          "timestamp": "2025-06-12T00:45:00+00:00",
          "measurement": 0.04437500238418579,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Intervals",
            "TOU": "0",
            "Unit": "kW"
          }
        },
        {
          "timestamp": "2025-06-12T01:00:00+00:00",
          "measurement": 0.04521875083446503,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Intervals",
            "TOU": "0",
            "Unit": "kW"
          }
        }
      ],
      "register_records": [
        {
          "timestamp": "2025-06-12T00:00:00+00:00",
          "measurement": 539.7667279996032,
          "uom": 3,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "DailyAccums",
            "TOU": "1",
            "Unit": "kWH"
          }
        },
        {
          "timestamp": "2025-06-12T05:00:00+00:00",
          "measurement": 0.3087500035762787,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Demands",
            "TOU": "1",
            "Unit": "kW"
          }
        }
      ]
    },
    {
      "meter_id": "45b3b77c-c662-4dfb-9703-37a891e7a528",
      "interval_records": [
        {
          "timestamp": "2025-06-12T00:15:00+00:00",
          "measurement": 0.05621875450015068,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Intervals",
            "TOU": "0",
            "Unit": "kW"
          }
        },
        {
          "timestamp": "2025-06-12T00:30:00+00:00",
          "measurement": 0.045625001192092896,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Intervals",
            "TOU": "0",
            "Unit": "kW"
          }
        },
        {
          "timestamp": "2025-06-12T00:45:00+00:00",
          "measurement": 0.04437500238418579,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Intervals",
            "TOU": "0",
            "Unit": "kW"
          }
        },
        {
          "timestamp": "2025-06-12T01:00:00+00:00",
          "measurement": 0.04521875083446503,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Intervals",
            "TOU": "0",
            "Unit": "kW"
          }
        }
      ],
      "register_records": [
        {
          "timestamp": "2025-06-12T00:00:00+00:00",
          "measurement": 539.7667279996032,
          "uom": 3,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "DailyAccums",
            "TOU": "1",
            "Unit": "kWH"
          }
        },
        {
          "timestamp": "2025-06-12T05:00:00+00:00",
          "measurement": 0.3087500035762787,
          "uom": 2,
          "attributes": {
            "Serial": "70028794",
            "Phase": "11",
            "Type": "Demands",
            "TOU": "1",
            "Unit": "kW"
          }
        }
      ]
    }
  ]
}
```

### 1️⃣ Bronze — Raw JSON (01_bronze_exploration.ipynb)

📂 notebooks/bronze/01_bronze_exploration.ipynb

What Bronze does
- Reads JSON files as-is
- Adds metadata
- NO parsing

