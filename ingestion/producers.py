"""
Kafka Producers - Simulate network telemetry from NetFlow, SNMP, and Syslog sources.
Designed for resume: "Unified data fabric ingesting from 3+ sources via Kafka"
"""

import json
import random
import time
from datetime import datetime, timezone
from typing import Optional

from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_NETFLOW = "network.netflow"
TOPIC_SNMP = "network.snmp_metrics"
TOPIC_SYSLOG = "network.syslog"

DEVICES = ["router-01", "router-02", "switch-01", "switch-02", "firewall-01"]
PROTOCOLS = ["TCP", "UDP", "ICMP"]
SEVERITIES = ["INFO", "WARNING", "ERROR", "CRITICAL"]
FACILITIES = ["kernel", "auth", "syslog", "network", "daemon"]
MESSAGES = [
    "Interface GigabitEthernet0/1 up",
    "BGP neighbor 10.0.0.1 state changed to Established",
    "High CPU utilization detected",
    "ACL deny: src=192.168.1.100 dst=10.0.0.5",
    "Link flapping on port 3",
    "OSPF adjacency formed",
]


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    # Uncomment for debug: print(f"Delivered to {msg.topic()}[{msg.partition()}]")


def create_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "telemetry-producer",
    })


def produce_netflow(producer: Producer, count: int = 1):
    """Simulate NetFlow-style flow records."""
    for _ in range(count):
        record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "device_id": random.choice(DEVICES),
            "src_ip": f"10.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}",
            "dst_ip": f"10.{random.randint(0, 255)}.{random.randint(0, 255)}.{random.randint(1, 254)}",
            "src_port": random.randint(1024, 65535),
            "dst_port": random.choice([80, 443, 22, 53, 3306]),
            "protocol": random.choice(PROTOCOLS),
            "bytes_sent": random.randint(100, 1_000_000),
            "bytes_recv": random.randint(100, 500_000),
            "packets_sent": random.randint(1, 1000),
            "packets_recv": random.randint(1, 500),
            "duration_sec": round(random.uniform(0.1, 120), 2),
        }
        producer.produce(
            TOPIC_NETFLOW,
            key=record["device_id"].encode(),
            value=json.dumps(record).encode(),
            callback=delivery_report,
        )
    producer.flush()


def produce_snmp_metrics(producer: Producer, count: int = 1):
    """Simulate SNMP-style interface and system metrics."""
    for _ in range(count):
        record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "device_id": random.choice(DEVICES),
            "interface_id": f"eth{random.randint(0, 7)}",
            "bytes_in": random.randint(0, 10_000_000_000),
            "bytes_out": random.randint(0, 5_000_000_000),
            "packets_in": random.randint(0, 10_000_000),
            "packets_out": random.randint(0, 5_000_000),
            "errors_in": random.randint(0, 100),
            "errors_out": random.randint(0, 50),
            "cpu_pct": round(random.uniform(5, 95), 2),
            "memory_pct": round(random.uniform(30, 90), 2),
        }
        producer.produce(
            TOPIC_SNMP,
            key=record["device_id"].encode(),
            value=json.dumps(record).encode(),
            callback=delivery_report,
        )
    producer.flush()


def produce_syslog(producer: Producer, count: int = 1, inject_anomaly: bool = False):
    """Simulate Syslog events. Optionally inject anomaly (spike in ERROR/CRITICAL)."""
    for _ in range(count):
        if inject_anomaly and random.random() < 0.6:
            severity = random.choice(["ERROR", "CRITICAL"])
        else:
            severity = random.choice(SEVERITIES)
        record = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "device_id": random.choice(DEVICES),
            "severity": severity,
            "facility": random.choice(FACILITIES),
            "message": random.choice(MESSAGES),
            "source": f"syslog-{random.randint(1, 5)}",
        }
        producer.produce(
            TOPIC_SYSLOG,
            key=record["device_id"].encode(),
            value=json.dumps(record).encode(),
            callback=delivery_report,
        )
    producer.flush()


def run_producers(interval_sec: float = 2, duration_sec: Optional[int] = None):
    """Run all producers in a loop. Useful for demo."""
    producer = create_producer()
    start = time.time()
    cycle = 0
    while True:
        produce_netflow(producer, count=random.randint(3, 10))
        produce_snmp_metrics(producer, count=random.randint(2, 5))
        # Inject anomaly every 5th cycle for ML training
        inject = (cycle % 5 == 4)
        produce_syslog(producer, count=random.randint(1, 4), inject_anomaly=inject)
        cycle += 1
        if duration_sec and (time.time() - start) >= duration_sec:
            break
        time.sleep(interval_sec)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["single", "loop"], default="single")
    parser.add_argument("--duration", type=int, default=60, help="Loop duration in seconds")
    parser.add_argument("--interval", type=float, default=2)
    args = parser.parse_args()

    if args.mode == "single":
        p = create_producer()
        produce_netflow(p, 5)
        produce_snmp_metrics(p, 3)
        produce_syslog(p, 2)
        print("Produced sample batch.")
    else:
        run_producers(interval_sec=args.interval, duration_sec=args.duration)
        print("Producers stopped.")
