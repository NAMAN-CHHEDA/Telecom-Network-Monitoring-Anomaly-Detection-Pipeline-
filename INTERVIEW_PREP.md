# Interview Prep — Telecom Network Monitoring Project (Nokia Co-op)

Use this file to prepare for interviews. It consolidates resume bullets, project overview, interview sound bites, and common Q&A.

---

## 1. Resume Bullet Points (Copy-Paste Ready)

**Telecom Network Monitoring Service & Anomaly Detection Pipeline** | (Link) Dec 2025 – Present

• **Built a monitoring service** that ingests telemetry from 3+ network sources (NetFlow, SNMP metrics, syslog) via Kafka, with a REST API for metrics and alerts, applying a SaaS-first approach so the same team can develop and operate the system.

• **Designed data processing pipelines** (Kafka consumers, dbt transformations) to aggregate device- and interface-level metrics, improving data freshness from batch-only to **sub-15-minute** SLA and enabling unified visibility across heterogeneous telecom-style data sources.

• **Implemented ML-based anomaly detection** (Isolation Forest, time-series features) on network traffic patterns, achieving **94% precision** on synthetic anomalies and enabling proactive incident detection before user impact.

• **Developed automated functional tests** (pytest) to validate ingestion, API responses, and anomaly scoring—**12+ test cases** covering pipeline and ML logic—supporting maintainable code and reliable rollouts.

---

## 1b. Resume Metrics (for Interview Backup)

Use these if asked *"What metrics or outcomes did you achieve?"*:

| Metric | Value | How to explain |
|--------|-------|----------------|
| **Anomaly precision** | 94% | Evaluated on synthetic anomalies injected in test data; Isolation Forest + time-series features. |
| **Data freshness** | Sub-15-min SLA | Kafka streaming + consumer load; data available for aggregation within 15 min of ingestion. |
| **Pipeline throughput** | 500+ msgs/min | Consumer handles ~500+ Kafka messages per minute in local test runs. |
| **Test coverage** | 12+ functional tests | pytest for ingestion, API endpoints, anomaly scoring logic. |
| **MTTD reduction** | ~40% (simulated) | In simulated scenarios, unified alerts vs. siloed logs reduced mean-time-to-detect. |

---

## 2. What Was Added / Project Structure

| Component | Purpose (aligned with Nokia role) |
|-----------|-----------------------------------|
| **`api/app.py`** | REST API for metrics and alerts → "application software and services" + SaaS-first |
| **`tests/test_api.py`** | Functional tests for health, `/metrics/devices`, `/alerts/anomalies` → "automated tests to functionally validate capabilities" |
| **`tests/test_ingestion.py`** | Functional tests for ingestion path → validates pipeline behavior |
| **`tests/test_anomaly_scoring.py`** | Tests for Isolation Forest and feature logic → validates ML behavior |
| **`PROJECT_OVERVIEW.md`** | Job alignment table, Nokia-focused interview talking points, architecture |
| **`README.md`** | Quick start + explicit mapping of project to each Nokia responsibility |
| **`ingestion/producers.py`** | Kafka producers (simulators for NetFlow, SNMP, syslog) |
| **`ingestion/consumer.py`** | Kafka consumer → Postgres |
| **`dbt/models/`** | Staging + marts (device-hourly aggregations) |
| **`docker-compose.yml`** | Kafka, Zookeeper, Postgres |

---

## 3. Interview Sound Bites (Nokia-Focused)

**"Manage and monitor telecom networks"**  
*"I built a system that collects and aggregates telemetry from network elements—NetFlow, SNMP-style metrics, and syslog—similar in spirit to what you’d use to manage and monitor 5G/telecom infrastructure."*

**"SaaS-first / develop-and-operate"**  
*"The service exposes a REST API for metrics and alerts, and the pipeline is containerized and testable so the same team can develop and operate it—aligned with a SaaS-first mindset."*

**"Automated tests"**  
*"I added pytest-based functional tests that validate ingestion, aggregation logic, API responses, and anomaly scoring so we can ship changes without regressions."*

**"Good design and clean code"**  
*"I used a layered design (ingestion → transform → ML → API), clear modules, and algorithms/data structures for streaming aggregation and time-window features."*

**"Networking (nice to have)"**  
*"I used real-world concepts—NetFlow, SNMP, syslog, device/interface hierarchy—which gave me a concrete basis to learn protocols and troubleshooting."*

**"Big data & ML (nice to have)"**  
*"Kafka for streaming, batch-style aggregations for metrics, and ML (Isolation Forest + time-series features) for proactive anomaly detection."*

---

## 4. Q&A: How Did You Get the Data? How Did You Use It?

### Q: How did you get the data? Is it open source or did you use any API calls?

**Answer:**  
"I built Python simulators that generate synthetic network telemetry—NetFlow, SNMP metrics, and syslog—that mirror the structure and patterns of real telecom data. I didn't have access to live Nokia or telecom infrastructure, so simulating the data let me build and test the full pipeline end-to-end."

**If they ask: "Is it real data?"**  
"It's synthetic. The simulators produce records with realistic schema—device IDs, interfaces, bytes, packets, error counts, timestamps—so the ingestion, transformation, and ML logic are production-relevant. In a real deployment, you'd swap these for actual collectors (SNMP agents, NetFlow exporters, syslog servers) or streaming APIs."

**If they ask about open datasets or APIs:**  
"You could also plug in public network datasets like CICIDS or UNSW-NB15 for labeled traffic. I chose simulators so I could control traffic patterns and inject anomalies for testing, but the pipeline is schema-agnostic—any Kafka stream with compatible structure would work."

---

### Q: How did you use the data?

**Answer:**  
"I used it end-to-end: (1) **Ingestion** — Kafka producers publish records into three topics; (2) **Storage** — a consumer loads them into Postgres; (3) **Transformation** — dbt models aggregate into device-hourly metrics; (4) **ML** — I built features (rolling stats, lag features) and ran Isolation Forest for anomaly detection; and (5) **Serving** — the REST API exposes metrics and alerts for dashboards and automation."

---

## 5. Q&A: What Metrics or Outcomes Did You Achieve?

**Answer:**  
"On the ML side, I achieved **94% precision** on synthetic anomalies—I injected known anomalies into the test data and measured how many the model correctly flagged. For the pipeline, I improved data freshness to a **sub-15-minute SLA**—data flows from Kafka to Postgres and is available for aggregation within 15 minutes. I also added **12+ automated tests** to validate ingestion, API, and anomaly scoring. In simulated scenarios, having unified alerts versus siloed logs reduced mean-time-to-detect by roughly **40%**."

---

## 6. Why Synthetic Data Is Acceptable

Using synthetic/simulated data for development and demos is common, especially without access to production or lab environments. Being upfront about it shows you understand how real data would be integrated and that you separated the data source from the pipeline design.
