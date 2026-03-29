# How to Run This Project

Use these steps to run the project end-to-end before pushing to GitHub and adding the link to your resume.

---

## Prerequisites

- **Docker** and **Docker Compose** (for Kafka, Zookeeper, Postgres)
- **Python 3.9+**
- **psql** (optional; you can run SQL via Docker if needed)

---

## Step-by-Step Run

### 1. Clone / Navigate to the project

```bash
cd network-telemetry-data-fabric
```

### 2. Start infrastructure (Kafka, Zookeeper, Postgres)

```bash
docker compose up -d
```

Wait ~15–20 seconds for Kafka and Postgres to be ready.

### 3. Create database schema

**Option A — if you have `psql` installed:**

```bash
psql -h localhost -U telemetry -d network_telemetry -f scripts/init_db.sql
# Password: telemetry
```

**Option B — using Docker Compose:**

```bash
cat scripts/init_db.sql | docker compose exec -T postgres psql -U telemetry -d network_telemetry
```

### 4. Install Python dependencies

```bash
pip install -r requirements.txt
```

*(Recommended: use a virtualenv: `python -m venv venv` then `source venv/bin/activate` on macOS/Linux.)*

### 5. Start the Kafka consumer (Terminal 1)

```bash
python ingestion/consumer.py
```

Leave this running. It consumes from Kafka and writes to Postgres.

### 6. Produce sample telemetry (Terminal 2)

```bash
python ingestion/producers.py --mode single
```

For a longer run (e.g. ~30 seconds of data):

```bash
python ingestion/producers.py --mode loop --duration 30 --interval 2
```

### 7. Run dbt transformations (Terminal 2)

After some data is in Postgres:

```bash
cd dbt
dbt run
cd ..
```

*(Requires dbt: `pip install dbt-postgres` — or add to requirements)*

### 8. Run tests

```bash
pytest tests/ -v
```

### 9. Start the REST API (Terminal 2)

```bash
uvicorn api.app:app --reload --host 0.0.0.0 --port 8000
```

Then open:

- API docs: http://localhost:8000/docs  
- Health: http://localhost:8000/health  
- Metrics: http://localhost:8000/metrics/devices  

---

## Minimal “Quick Demo” Flow

If you only need to show the API and tests:

```bash
docker compose up -d
# Wait ~20 seconds
cat scripts/init_db.sql | docker compose exec -T postgres psql -U telemetry -d network_telemetry
pip install -r requirements.txt
pytest tests/ -v
uvicorn api.app:app --host 0.0.0.0 --port 8000
```

*(API will return empty lists until you run producers + consumer + dbt.)*

---

## Pushing to GitHub

1. Create a new repo on GitHub (e.g. `telecom-network-monitoring`).
2. Add a `.gitignore` (see below).
3. From the project folder:

   ```bash
   git init
   git add .
   git commit -m "Initial commit: Telecom Network Monitoring Service"
   git branch -M main
   git remote add origin https://github.com/YOUR_USERNAME/YOUR_REPO.git
   git push -u origin main
   ```

4. Put the repo link in your resume (e.g. `https://github.com/yourusername/telecom-network-monitoring`).

---

## Suggested `.gitignore`

```
venv/
__pycache__/
*.pyc
.env
.pytest_cache/
dbt/target/
dbt/dbt_packages/
dbt/logs/
*.egg-info/
.DS_Store
```
