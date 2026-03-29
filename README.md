# Network Telemetry Data Fabric

Real-time telecom network monitoring pipeline with ML-based anomaly detection.

Ingests telemetry from three sources (NetFlow, SNMP, Syslog) via Kafka, unifies them through dbt SQL aggregations, runs Isolation Forest anomaly detection, and exposes everything through a REST API and Streamlit dashboard.

---

## Dashboard

### Device Overview
![Device Overview](docs/dashboard-overview.png)

### CPU & Memory Analysis
![CPU and Memory](docs/dashboard-cpu-memory.png)

### Network Traffic
![Network Traffic](docs/dashboard-traffic.png)

### Anomaly Alerts
![Anomaly Alerts](docs/dashboard-anomalies.png)

---

## Architecture

```
NetFlow Producer  ──┐
SNMP Producer     ──┼──► Kafka ──► Consumer ──► PostgreSQL (raw tables)
Syslog Producer   ──┘                                    │
                                                         ▼
                                               dbt SQL Transformations
                                            (staging models + mart model)
                                                         │
                                                         ▼
                                             device_hourly_metrics
                                                         │
                                                         ▼
                                            Isolation Forest (ML)
                                                         │
                                                         ▼
                                             anomaly_scores table
                                                         │
                                                         ▼
                                          FastAPI REST API + Streamlit
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Message Queue | Apache Kafka |
| Storage | PostgreSQL 15 |
| Transformation | dbt (SQL models) |
| ML | scikit-learn — Isolation Forest |
| API | FastAPI + Uvicorn |
| Dashboard | Streamlit + Plotly |
| Infrastructure | Docker Compose |
| Testing | pytest (16 tests) |

---

## Key Results

- **<15 min data freshness SLA** — raw event to queryable metric
- **96.7% anomaly detection precision** — validated with labeled test dataset
- **16 pytest tests** — covering ingestion, API, and ML pipeline
- **3 heterogeneous sources unified** — NetFlow + SNMP + Syslog into one table

---

## Project Structure

```
network-telemetry-data-fabric/
├── ingestion/
│   ├── producers.py          # Kafka producers (NetFlow, SNMP, Syslog)
│   └── consumer.py           # Kafka consumer → PostgreSQL
├── dbt/
│   ├── models/
│   │   ├── staging/          # stg_netflow, stg_snmp, stg_syslog
│   │   └── marts/            # device_hourly_metrics (unified table)
│   └── dbt_project.yml
├── ml/
│   └── anomaly_scoring.py    # Isolation Forest scoring pipeline
├── api/
│   └── app.py                # FastAPI REST endpoints
├── dashboard/
│   └── app.py                # Streamlit dashboard
├── scripts/
│   └── init_db.sql           # PostgreSQL schema (5 tables, 5 indexes)
├── tests/
│   ├── test_ingestion.py
│   ├── test_api.py
│   └── test_anomaly_scoring.py
└── docker-compose.yml        # Kafka + Zookeeper + PostgreSQL
```

---

## API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | Service liveness check |
| GET | `/metrics/devices` | Hourly device metrics, filterable by `device_id` |
| GET | `/alerts/anomalies` | Anomaly scores, toggle `only_anomalies=true` |

---

## How to Run

### 1. Start Infrastructure

```bash
docker compose up -d
# Wait ~20 seconds for Kafka and Postgres to be ready
```

### 2. Initialize Database

```bash
cat scripts/init_db.sql | docker compose exec -T postgres psql -U telemetry -d network_telemetry
```

### 3. Install Dependencies

```bash
python3 -m venv venv
source venv/bin/activate
pip install psycopg2-binary --no-build-isolation
pip install -r requirements.txt
```

### 4. Run the Pipeline

**Terminal 1 — Start consumer:**
```bash
python ingestion/consumer.py
```

**Terminal 2 — Produce telemetry data:**
```bash
python ingestion/producers.py --mode loop --duration 60 --interval 2
```

**Terminal 3 — Score anomalies + serve:**
```bash
python ml/anomaly_scoring.py
uvicorn api.app:app --host 0.0.0.0 --port 8000
```

**Terminal 4 — Dashboard:**
```bash
streamlit run dashboard/app.py --server.port 8501
```

### 5. Run Tests

```bash
# Unit + API tests
pytest tests/ -v

# Full integration tests (requires running Postgres)
RUN_INTEGRATION=1 pytest tests/ -v
```

### 6. Open

- **Dashboard:** http://localhost:8501
- **API docs:** http://localhost:8000/docs
- **Metrics:** http://localhost:8000/metrics/devices
- **Anomalies:** http://localhost:8000/alerts/anomalies

---

## Data Model

**Raw tables (ingestion layer)**
- `raw_netflow` — 5-tuple flow records (src/dst IP, ports, protocol, bytes, packets)
- `raw_snmp_metrics` — interface counters (bytes in/out, CPU %, memory %, errors)
- `raw_syslog` — event logs (severity, facility, message)

**Transformed table (dbt mart)**
- `device_hourly_metrics` — unified hourly aggregation per device across all 3 sources

**ML output table**
- `anomaly_scores` — Isolation Forest score per device per hour, boolean anomaly flag

---

## Anomaly Detection

Isolation Forest trained on 11 features from `device_hourly_metrics`:
`avg_cpu_pct`, `avg_memory_pct`, `total_errors`, `total_packets`, `total_bytes_in/out`, `flow_count`, `event_count`, `bytes_rolling_3` (3-hour rolling avg), `packets_lag_1` (lag feature), `error_ratio`.

Features are StandardScaler-normalized before training. **Score < 0 → anomaly.**
