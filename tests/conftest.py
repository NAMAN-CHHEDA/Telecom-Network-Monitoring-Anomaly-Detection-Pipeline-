"""Pytest configuration and fixtures for functional tests."""

import os
import sys

import pytest

# Ensure project root and ingestion/api are on path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "api"))


@pytest.fixture(scope="session")
def pg_config():
    return {
        "host": os.getenv("PG_HOST", "localhost"),
        "port": int(os.getenv("PG_PORT", "5432")),
        "dbname": os.getenv("PG_DB", "network_telemetry"),
        "user": os.getenv("PG_USER", "telemetry"),
        "password": os.getenv("PG_PASSWORD", "telemetry"),
    }
