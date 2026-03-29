# Telecom Network Monitoring Service & Anomaly Detection Pipeline

**Positioned for:** Nokia Co-op — *application software and services that manage and monitor Nokia's telecom networks* (Sunnyvale, May–Aug 2026)

---

## Why This Project Fits the Nokia Role

| Job requirement | How this project shows it |
|-----------------|---------------------------|
| **Manage & monitor telecom networks** | Ingest and aggregate telemetry from network elements (NetFlow, SNMP, syslog) and detect anomalies — directly analogous to monitoring 5G/telecom infrastructure. |
| **SaaS-first mindset** | REST API service for metrics/alerts; pipeline and dashboards are built to be *developed and operated* by the same team (config-driven, containerized, testable). |
| **Automated tests** | Pytest suite that functionally validates ingestion, aggregation, and anomaly scoring so changes don’t break capabilities. |
| **Good design & software engineering** | Layered design (ingestion → transform → ML → API), clear modules, and use of algorithms/data structures (e.g., streaming aggregation, time-window features). |
| **Networking (nice to have)** | Uses real-world concepts: NetFlow, SNMP, syslog, device/interface hierarchy — easy to discuss protocols and troubleshooting. |
| **Big data (nice to have)** | Kafka streaming, batch processing (Spark-style aggregations in dbt/Python), data pipeline design. |
| **AI/ML (nice to have)** | Anomaly detection (Isolation Forest) on network traffic with time-series feature engineering. |

---

## Resume Bullet Points (Copy-Paste Ready for Nokia)

**Telecom Network Monitoring Service & Anomaly Detection Pipeline** | (Link) Dec 2025 – Present

• **Built a monitoring service** that ingests telemetry from multiple network sources (NetFlow, SNMP metrics, syslog) via Kafka, with a REST API for metrics and alerts, applying a SaaS-first approach so the same team can develop and operate the system.

• **Designed data processing pipelines** (Kafka consumers, dbt transformations) to aggregate device- and interface-level metrics, improving data freshness to sub-hour and enabling unified visibility across heterogeneous telecom-style data sources.

• **Implemented ML-based anomaly detection** (Isolation Forest, time-series features) on network traffic patterns to proactively flag anomalies, with automated tests to functionally validate ingestion, aggregation, and scoring before deployment.

• **Developed automated functional tests** (pytest) to validate ingestion, API responses, and anomaly scoring, supporting maintainable code and reliable rollouts in a fast-paced environment.

---

## Tech Stack (Resume-Aligned for Nokia)

| Layer | Technologies |
|-------|--------------|
| Application / Services | Python, REST API (FastAPI/Flask), Docker |
| Ingestion / Big Data | Kafka, Python producers & consumers |
| Transformation | dbt, SQL (Postgres); batch aggregation patterns |
| ML | scikit-learn (Isolation Forest), Pandas, time-series features |
| Testing | pytest — functional tests for pipelines and API |
| Infra | Docker, Docker Compose |

---

## Architecture Overview

```
┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
│   NetFlow       │  │  SNMP Metrics   │  │  Syslog/Events  │
│   Simulator     │  │  Simulator      │  │  Simulator      │
└────────┬────────┘  └────────┬────────┘  └────────┬────────┘
         │                    │                    │
         └────────────────────┼────────────────────┘
                              ▼
                    ┌─────────────────┐
                    │     KAFKA       │
                    │  (3 topics)     │
                    └────────┬────────┘
                             │
              ┌──────────────┼──────────────┐
              ▼              ▼              ▼
     ┌─────────────┐  ┌─────────────┐  ┌─────────────┐
     │  Consumer   │  │  dbt        │  │  ML         │
     │  → Postgres │  │  (marts)    │  │  (anomaly)  │
     └──────┬──────┘  └──────┬──────┘  └──────┬──────┘
            │                │                │
            └────────────────┼────────────────┘
                             ▼
                    ┌─────────────────┐
                    │    Postgres     │
                    └────────┬────────┘
                             │
              ┌──────────────┴──────────────┐
              ▼                             ▼
     ┌─────────────────┐          ┌─────────────────┐
     │  REST API       │          │  Dashboard      │
     │  (metrics/      │          │  (Streamlit)    │
     │   alerts)       │          │                 │
     └─────────────────┘          └─────────────────┘
```

---

## Interview Talking Points (Nokia-Focused)

1. **Telecom network monitoring**: “I built a system that collects and aggregates telemetry from network elements—similar in spirit to what you’d use to manage and monitor 5G/telecom infrastructure—with NetFlow, SNMP-style metrics, and syslog.”
2. **SaaS-first / develop-and-operate**: “The service exposes a REST API for metrics and alerts, and the pipeline is containerized and testable so the same team can develop and operate it—aligned with a SaaS-first mindset.”
3. **Automated tests**: “I added pytest-based functional tests that validate ingestion, aggregation logic, and anomaly scoring so we can ship changes without regressions.”
4. **Design and clean code**: “I used a layered design (ingestion → transform → ML → API), clear modules, and algorithms/data structures for streaming aggregation and time-window features.”
5. **Networking**: “I used real-world concepts—NetFlow, SNMP, syslog, device/interface hierarchy—which gave me a concrete basis to learn protocols and troubleshooting.”
6. **Big data & ML**: “Kafka for streaming, batch-style aggregations for metrics, and ML (Isolation Forest + time-series features) for proactive anomaly detection.”
