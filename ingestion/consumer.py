"""
Kafka Consumer - Consume from 3 topics and load into Postgres.
Part of the data fabric: unified sink for heterogeneous sources.
"""

import json
import os
import sys
from datetime import datetime
from typing import Any, Dict

import psycopg2
from confluent_kafka import Consumer, KafkaError
from confluent_kafka.serialization import SerializationContext, StringDeserializer

# Add parent for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_NETFLOW = "network.netflow"
TOPIC_SNMP = "network.snmp_metrics"
TOPIC_SYSLOG = "network.syslog"

PG_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "network_telemetry"),
    "user": os.getenv("PG_USER", "telemetry"),
    "password": os.getenv("PG_PASSWORD", "telemetry"),
}


def get_conn():
    return psycopg2.connect(**PG_CONFIG)


def insert_netflow(conn, record: Dict[str, Any]):
    with conn.cursor() as cur:
        ts = datetime.fromisoformat(record["ts"].replace("Z", "+00:00"))
        cur.execute("""
            INSERT INTO raw_netflow (ts, device_id, src_ip, dst_ip, src_port, dst_port,
                protocol, bytes_sent, bytes_recv, packets_sent, packets_recv, duration_sec)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            ts, record["device_id"], record["src_ip"], record["dst_ip"],
            record["src_port"], record["dst_port"], record["protocol"],
            record["bytes_sent"], record["bytes_recv"],
            record["packets_sent"], record["packets_recv"],
            record["duration_sec"]
        ))
    conn.commit()


def insert_snmp(conn, record: Dict[str, Any]):
    with conn.cursor() as cur:
        ts = datetime.fromisoformat(record["ts"].replace("Z", "+00:00"))
        cur.execute("""
            INSERT INTO raw_snmp_metrics (ts, device_id, interface_id, bytes_in, bytes_out,
                packets_in, packets_out, errors_in, errors_out, cpu_pct, memory_pct)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            ts, record["device_id"], record["interface_id"],
            record["bytes_in"], record["bytes_out"],
            record["packets_in"], record["packets_out"],
            record.get("errors_in", 0), record.get("errors_out", 0),
            record["cpu_pct"], record["memory_pct"]
        ))
    conn.commit()


def insert_syslog(conn, record: Dict[str, Any]):
    with conn.cursor() as cur:
        ts = datetime.fromisoformat(record["ts"].replace("Z", "+00:00"))
        cur.execute("""
            INSERT INTO raw_syslog (ts, device_id, severity, facility, message, source)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            ts, record["device_id"], record["severity"], record["facility"],
            record["message"], record.get("source", "")
        ))
    conn.commit()


def run_consumer():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "telemetry-consumer",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC_NETFLOW, TOPIC_SNMP, TOPIC_SYSLOG])
    conn = get_conn()
    msg_count = 0

    try:
        while True:
            msg = consumer.poll(timeout=5.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Consumer error: {msg.error()}")
                break

            topic = msg.topic()
            try:
                data = json.loads(msg.value().decode())
            except Exception as e:
                print(f"Parse error: {e}")
                continue

            try:
                if topic == TOPIC_NETFLOW:
                    insert_netflow(conn, data)
                elif topic == TOPIC_SNMP:
                    insert_snmp(conn, data)
                elif topic == TOPIC_SYSLOG:
                    insert_syslog(conn, data)
                msg_count += 1
                if msg_count % 50 == 0:
                    print(f"Processed {msg_count} messages")
            except Exception as e:
                print(f"Insert error for {topic}: {e}")
                conn.rollback()

    finally:
        consumer.close()
        conn.close()
        print(f"Consumer stopped. Total: {msg_count}")


if __name__ == "__main__":
    run_consumer()
