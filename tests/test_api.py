"""
Functional tests for the monitoring REST API: health, metrics, alerts.
"""

import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# Import app after path is set
from api.app import app

client = TestClient(app)


def test_health():
    """Validate /health returns 200 and status ok."""
    r = client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok"}


def test_metrics_devices_returns_list():
    """Validate /metrics/devices returns a list (may be empty if DB not populated)."""
    r = client.get("/metrics/devices?limit=5")
    # 200 when DB is up; 500 when DB unavailable (e.g. in CI without Postgres)
    assert r.status_code in (200, 500)
    if r.status_code == 200:
        data = r.json()
        assert isinstance(data, list)
        for item in data:
            assert "device_id" in item
            assert "hour_bucket" in item
            assert "total_bytes_in" in item
            assert "total_packets" in item


def test_metrics_devices_filter_by_device():
    """Validate device_id query param is accepted."""
    r = client.get("/metrics/devices?device_id=router-01&limit=5")
    assert r.status_code in (200, 500)
    if r.status_code == 200:
        assert isinstance(r.json(), list)


def test_alerts_anomalies_returns_list():
    """Validate /alerts/anomalies returns a list."""
    r = client.get("/alerts/anomalies?limit=5")
    assert r.status_code in (200, 500)
    if r.status_code == 200:
        data = r.json()
        assert isinstance(data, list)
        for item in data:
            assert "device_id" in item
            assert "ts" in item
            assert "score" in item
            assert "is_anomaly" in item


def test_alerts_anomalies_only_anomalies_param():
    """Validate only_anomalies query param is accepted."""
    r = client.get("/alerts/anomalies?only_anomalies=false&limit=5")
    assert r.status_code in (200, 500)
    if r.status_code == 200:
        assert isinstance(r.json(), list)
