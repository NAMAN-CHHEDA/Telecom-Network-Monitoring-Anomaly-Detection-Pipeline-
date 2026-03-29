"""
Real Data Producers
Replaces synthetic data with actual system telemetry from this machine.

What maps to what:
  Synthetic "devices"     → Real network interfaces (en0, lo0, awdl0, llw0)
  Synthetic SNMP metrics  → psutil: real bytes, packets, errors, CPU%, memory%
  Synthetic NetFlow       → psutil: per-interface traffic deltas each interval
  Synthetic Syslog        → macOS unified log: real system log events

Run:  python ingestion/real_producers.py --duration 60 --interval 5
"""

import json
import subprocess
import time
import re
import socket
from datetime import datetime, timezone
from typing import Optional

import psutil
from confluent_kafka import Producer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_NETFLOW   = "network.netflow"
TOPIC_SNMP      = "network.snmp_metrics"
TOPIC_SYSLOG    = "network.syslog"

# Only interfaces that carry real traffic (skip virtual/empty ones)
ACTIVE_INTERFACES = ["en0", "lo0", "awdl0", "llw0"]

# macOS log severities → our schema
SEVERITY_MAP = {
    "Default": "INFO",
    "Info":    "INFO",
    "Debug":   "INFO",
    "Notice":  "INFO",
    "Error":   "ERROR",
    "Fault":   "CRITICAL",
    "Warning": "WARNING",
}


def delivery_report(err, msg):
    if err:
        print(f"  [Kafka] Delivery failed: {err}")


def create_producer() -> Producer:
    return Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "real-telemetry-producer",
    })


def get_local_ip() -> str:
    """Get this machine's primary IP address."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"


# ── SNMP Producer (real interface metrics) ────────────────────────────────────

def produce_real_snmp(producer: Producer, prev_counters: dict) -> dict:
    """
    Poll real network interface stats via psutil.
    Each interface = one SNMP record (mirrors how real SNMP polls router interfaces).
    Returns updated counters for delta calculation next call.
    """
    cpu_pct    = psutil.cpu_percent(interval=None)
    memory_pct = psutil.virtual_memory().percent
    now        = datetime.now(timezone.utc)
    counters   = psutil.net_io_counters(pernic=True)

    new_counters = {}
    published = 0

    for iface in ACTIVE_INTERFACES:
        if iface not in counters:
            continue

        curr = counters[iface]
        new_counters[iface] = curr

        # Calculate deltas (traffic since last poll) — same as SNMP counter deltas
        if iface in prev_counters:
            prev = prev_counters[iface]
            bytes_in    = max(0, curr.bytes_recv  - prev.bytes_recv)
            bytes_out   = max(0, curr.bytes_sent  - prev.bytes_sent)
            packets_in  = max(0, curr.packets_recv - prev.packets_recv)
            packets_out = max(0, curr.packets_sent - prev.packets_sent)
            errors_in   = max(0, curr.errin  - prev.errin)
            errors_out  = max(0, curr.errout - prev.errout)
        else:
            # First run — use absolute counters
            bytes_in    = curr.bytes_recv
            bytes_out   = curr.bytes_sent
            packets_in  = curr.packets_recv
            packets_out = curr.packets_sent
            errors_in   = curr.errin
            errors_out  = curr.errout

        record = {
            "ts":          now.isoformat(),
            "device_id":   iface,               # interface name = device id
            "interface_id": iface,
            "bytes_in":    bytes_in,
            "bytes_out":   bytes_out,
            "packets_in":  packets_in,
            "packets_out": packets_out,
            "errors_in":   errors_in,
            "errors_out":  errors_out,
            "cpu_pct":     cpu_pct,             # whole-machine CPU (same per interface)
            "memory_pct":  memory_pct,
        }

        producer.produce(
            TOPIC_SNMP,
            key=iface.encode(),
            value=json.dumps(record).encode(),
            callback=delivery_report,
        )
        published += 1

    producer.flush()
    print(f"  [SNMP]   {published} real interface records  |  CPU={cpu_pct:.1f}%  MEM={memory_pct:.1f}%")
    return new_counters


# ── NetFlow Producer (real traffic as flow records) ───────────────────────────

def produce_real_netflow(producer: Producer, prev_counters: dict):
    """
    Converts per-interface traffic deltas into NetFlow-style records.
    Each interface produces one flow record per interval.
    Without per-connection data (needs root), we use interface-level flows.
    """
    local_ip = get_local_ip()
    now      = datetime.now(timezone.utc)
    counters = psutil.net_io_counters(pernic=True)

    published = 0
    for iface in ACTIVE_INTERFACES:
        if iface not in counters or iface not in prev_counters:
            continue

        curr = counters[iface]
        prev = prev_counters[iface]

        bytes_sent  = max(0, curr.bytes_sent  - prev.bytes_sent)
        bytes_recv  = max(0, curr.bytes_recv  - prev.bytes_recv)
        pkts_sent   = max(0, curr.packets_sent  - prev.packets_sent)
        pkts_recv   = max(0, curr.packets_recv  - prev.packets_recv)

        if bytes_sent == 0 and bytes_recv == 0:
            continue  # Skip silent interfaces

        record = {
            "ts":           now.isoformat(),
            "device_id":    iface,
            "src_ip":       local_ip,
            "dst_ip":       "0.0.0.0",          # aggregate flow (no per-connection perms)
            "src_port":     0,
            "dst_port":     0,
            "protocol":     "MIXED",
            "bytes_sent":   bytes_sent,
            "bytes_recv":   bytes_recv,
            "packets_sent": pkts_sent,
            "packets_recv": pkts_recv,
            "duration_sec": 5.0,                # one 5-second sampling window
        }

        producer.produce(
            TOPIC_NETFLOW,
            key=iface.encode(),
            value=json.dumps(record).encode(),
            callback=delivery_report,
        )
        published += 1

    producer.flush()
    if published:
        print(f"  [NetFlow] {published} real interface flows published")


# ── Syslog Producer (real macOS system logs) ──────────────────────────────────

def produce_real_syslog(producer: Producer, since_seconds: int = 10):
    """
    Reads real macOS system logs from the last N seconds using 'log show'.
    Parses and publishes to the syslog Kafka topic.
    """
    try:
        result = subprocess.run(
            ["/usr/bin/log", "show", "--last", f"{since_seconds}s", "--style", "compact"],
            capture_output=True, text=True, timeout=8
        )
        lines = [l for l in result.stdout.strip().split("\n")
                 if l and not l.startswith("Timestamp")]
    except subprocess.TimeoutExpired:
        print("  [Syslog] Log fetch timed out — skipping")
        return
    except Exception as e:
        print(f"  [Syslog] Error reading logs: {e}")
        return

    now = datetime.now(timezone.utc)
    published = 0

    # macOS compact format: "2026-03-28 20:01:26.128 Df powerd[348:abc] message"
    # Type codes: Df=Default, In=Info, Er=Error, Fa=Fault, Db=Debug
    TYPE_MAP = {"Df": "INFO", "In": "INFO", "Db": "INFO", "Er": "ERROR", "Fa": "CRITICAL"}
    pattern = re.compile(
        r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\.\S+\s+(\w+)\s+(\S+)\[[\d:a-f]+\]\s+(.+)$"
    )

    for line in lines[:20]:           # cap at 20 per cycle
        m = pattern.match(line.strip())
        if not m:
            continue

        _, type_code, process, message = m.groups()
        severity = TYPE_MAP.get(type_code, "INFO")

        record = {
            "ts":       now.isoformat(),
            "device_id": "en0",              # log events attributed to main interface
            "severity":  severity,
            "facility":  process[:32],       # process name as facility
            "message":   message[:200],
            "source":    "macos-unified-log",
        }

        producer.produce(
            TOPIC_SYSLOG,
            key="en0".encode(),
            value=json.dumps(record).encode(),
            callback=delivery_report,
        )
        published += 1

    producer.flush()
    print(f"  [Syslog] {published} real log events from last {since_seconds}s")


# ── Main Loop ─────────────────────────────────────────────────────────────────

def run(interval_sec: float = 5, duration_sec: Optional[int] = None):
    producer      = create_producer()
    prev_counters = {}
    start         = time.time()
    cycle         = 0

    print(f"Real producer started — polling every {interval_sec}s")
    print(f"Monitoring interfaces: {ACTIVE_INTERFACES}")
    print(f"Local IP: {get_local_ip()}")
    print("-" * 50)

    # Warm-up: get initial counter snapshot
    prev_counters = {
        iface: stats
        for iface, stats in psutil.net_io_counters(pernic=True).items()
        if iface in ACTIVE_INTERFACES
    }
    time.sleep(interval_sec)

    while True:
        cycle += 1
        print(f"\nCycle {cycle}  [{datetime.now().strftime('%H:%M:%S')}]")

        # Publish all three data types
        prev_counters = produce_real_snmp(producer, prev_counters)
        produce_real_netflow(producer, prev_counters)
        produce_real_syslog(producer, since_seconds=int(interval_sec) + 2)

        if duration_sec and (time.time() - start) >= duration_sec:
            break

        time.sleep(interval_sec)

    print("\nReal producers stopped.")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int,   default=60,  help="Run duration in seconds")
    parser.add_argument("--interval", type=float, default=5,   help="Poll interval in seconds")
    args = parser.parse_args()
    run(interval_sec=args.interval, duration_sec=args.duration)
