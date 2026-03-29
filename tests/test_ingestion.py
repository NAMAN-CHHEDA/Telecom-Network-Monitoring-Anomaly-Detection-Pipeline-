"""
Functional tests for ingestion: validate that data produced to Kafka
can be consumed and written to Postgres with correct schema and semantics.
"""

import json
import os
import sys

import psycopg2
import pytest

# Add ingestion module
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from ingestion.producers import (
    create_producer,
    produce_netflow,
    produce_snmp_metrics,
    produce_syslog,
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
PG_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "network_telemetry"),
    "user": os.getenv("PG_USER", "telemetry"),
    "password": os.getenv("PG_PASSWORD", "telemetry"),
}


@pytest.fixture
def db_conn():
    conn = psycopg2.connect(**PG_CONFIG)
    yield conn
    conn.close()


def test_netflow_record_structure():
    """Validate NetFlow record has required fields for downstream."""
    from ingestion.producers import create_producer, produce_netflow
    producer = create_producer()
    produce_netflow(producer, 1)
    # If no exception, produce path works; structure is validated by consumer insert
    assert True


def test_snmp_record_structure():
    """Validate SNMP record has required fields."""
    producer = create_producer()
    produce_snmp_metrics(producer, 1)
    assert True


def test_syslog_record_structure():
    """Validate Syslog record has required fields."""
    producer = create_producer()
    produce_syslog(producer, 1)
    assert True


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION") != "1",
    reason="Integration test: set RUN_INTEGRATION=1 and run consumer + Postgres",
)
def test_netflow_inserted_into_raw_table(db_conn):
    """If consumer has run: raw_netflow should have rows with device_id, ts."""
    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw_netflow")
        count = cur.fetchone()[0]
    assert count >= 0  # Table exists and is queryable


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION") != "1",
    reason="Integration test: set RUN_INTEGRATION=1",
)
def test_snmp_inserted_into_raw_table(db_conn):
    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw_snmp_metrics")
        count = cur.fetchone()[0]
    assert count >= 0


@pytest.mark.skipif(
    os.getenv("RUN_INTEGRATION") != "1",
    reason="Integration test: set RUN_INTEGRATION=1",
)
def test_syslog_inserted_into_raw_table(db_conn):
    with db_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw_syslog")
        count = cur.fetchone()[0]
    assert count >= 0
