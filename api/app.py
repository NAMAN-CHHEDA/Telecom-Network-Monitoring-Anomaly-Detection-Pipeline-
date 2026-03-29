"""
REST API for telecom network monitoring — metrics and alerts.
SaaS-first: same team can develop and operate; consumed by dashboards and automation.
"""

import os
from contextlib import asynccontextmanager
from typing import List, Optional

import psycopg2
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

PG_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "network_telemetry"),
    "user": os.getenv("PG_USER", "telemetry"),
    "password": os.getenv("PG_PASSWORD", "telemetry"),
}


def get_conn():
    return psycopg2.connect(**PG_CONFIG)


class DeviceMetric(BaseModel):
    device_id: str
    hour_bucket: str
    total_bytes_in: int
    total_bytes_out: int
    total_packets: int
    total_errors: int
    avg_cpu_pct: float
    avg_memory_pct: float
    flow_count: int
    event_count: int


class AnomalyAlert(BaseModel):
    device_id: str
    ts: str
    score: float
    is_anomaly: bool


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    # Shutdown if needed


app = FastAPI(
    title="Telecom Network Monitoring API",
    description="Metrics and alerts for network telemetry pipeline",
    lifespan=lifespan,
)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics/devices", response_model=List[DeviceMetric])
def get_device_metrics(
    device_id: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
):
    """Return aggregated device metrics (from device_hourly_metrics)."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            if device_id:
                cur.execute(
                    """
                    SELECT device_id, hour_bucket::text, total_bytes_in, total_bytes_out,
                           total_packets, total_errors, avg_cpu_pct, avg_memory_pct,
                           flow_count, event_count
                    FROM device_hourly_metrics
                    WHERE device_id = %s
                    ORDER BY hour_bucket DESC
                    LIMIT %s
                    """,
                    (device_id, limit),
                )
            else:
                cur.execute(
                    """
                    SELECT device_id, hour_bucket::text, total_bytes_in, total_bytes_out,
                           total_packets, total_errors, avg_cpu_pct, avg_memory_pct,
                           flow_count, event_count
                    FROM device_hourly_metrics
                    ORDER BY hour_bucket DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
            rows = cur.fetchall()
        return [
            DeviceMetric(
                device_id=r[0],
                hour_bucket=str(r[1]),
                total_bytes_in=r[2],
                total_bytes_out=r[3],
                total_packets=r[4],
                total_errors=r[5],
                avg_cpu_pct=float(r[6]),
                avg_memory_pct=float(r[7]),
                flow_count=r[8],
                event_count=r[9],
            )
            for r in rows
        ]
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        conn.close()


@app.get("/alerts/anomalies", response_model=List[AnomalyAlert])
def get_anomaly_alerts(
    device_id: Optional[str] = Query(None),
    only_anomalies: bool = Query(True),
    limit: int = Query(50, ge=1, le=500),
):
    """Return anomaly scores; filter to is_anomaly=True by default."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            if device_id and only_anomalies:
                cur.execute(
                    """
                    SELECT device_id, ts::text, score, is_anomaly
                    FROM anomaly_scores
                    WHERE device_id = %s AND is_anomaly = true
                    ORDER BY ts DESC
                    LIMIT %s
                    """,
                    (device_id, limit),
                )
            elif device_id:
                cur.execute(
                    """
                    SELECT device_id, ts::text, score, is_anomaly
                    FROM anomaly_scores
                    WHERE device_id = %s
                    ORDER BY ts DESC
                    LIMIT %s
                    """,
                    (device_id, limit),
                )
            elif only_anomalies:
                cur.execute(
                    """
                    SELECT device_id, ts::text, score, is_anomaly
                    FROM anomaly_scores
                    WHERE is_anomaly = true
                    ORDER BY ts DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
            else:
                cur.execute(
                    """
                    SELECT device_id, ts::text, score, is_anomaly
                    FROM anomaly_scores
                    ORDER BY ts DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
            rows = cur.fetchall()
        return [
            AnomalyAlert(device_id=r[0], ts=str(r[1]), score=float(r[2]), is_anomaly=r[3])
            for r in rows
        ]
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        conn.close()


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
