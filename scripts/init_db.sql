-- Network Telemetry Data Fabric - Schema

-- Raw NetFlow-style records
CREATE TABLE IF NOT EXISTS raw_netflow (
    id SERIAL PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    device_id VARCHAR(64) NOT NULL,
    src_ip VARCHAR(45) NOT NULL,
    dst_ip VARCHAR(45) NOT NULL,
    src_port INT NOT NULL,
    dst_port INT NOT NULL,
    protocol VARCHAR(16) NOT NULL,
    bytes_sent BIGINT NOT NULL,
    bytes_recv BIGINT NOT NULL,
    packets_sent INT NOT NULL,
    packets_recv INT NOT NULL,
    duration_sec FLOAT NOT NULL
);

-- Raw SNMP-style metrics
CREATE TABLE IF NOT EXISTS raw_snmp_metrics (
    id SERIAL PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    device_id VARCHAR(64) NOT NULL,
    interface_id VARCHAR(32) NOT NULL,
    bytes_in BIGINT NOT NULL,
    bytes_out BIGINT NOT NULL,
    packets_in INT NOT NULL,
    packets_out INT NOT NULL,
    errors_in INT NOT NULL DEFAULT 0,
    errors_out INT NOT NULL DEFAULT 0,
    cpu_pct FLOAT NOT NULL,
    memory_pct FLOAT NOT NULL
);

-- Raw Syslog events
CREATE TABLE IF NOT EXISTS raw_syslog (
    id SERIAL PRIMARY KEY,
    ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    device_id VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL,
    facility VARCHAR(32) NOT NULL,
    message TEXT NOT NULL,
    source VARCHAR(128)
);

-- Aggregated device metrics (dbt output)
CREATE TABLE IF NOT EXISTS device_hourly_metrics (
    id SERIAL PRIMARY KEY,
    device_id VARCHAR(64) NOT NULL,
    hour_bucket TIMESTAMPTZ NOT NULL,
    total_bytes_in BIGINT NOT NULL,
    total_bytes_out BIGINT NOT NULL,
    total_packets INT NOT NULL,
    total_errors INT NOT NULL,
    avg_cpu_pct FLOAT NOT NULL,
    avg_memory_pct FLOAT NOT NULL,
    flow_count INT NOT NULL,
    event_count INT NOT NULL
);

-- Anomaly scores (ML output)
CREATE TABLE IF NOT EXISTS anomaly_scores (
    id SERIAL PRIMARY KEY,
    device_id VARCHAR(64) NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    score FLOAT NOT NULL,
    is_anomaly BOOLEAN NOT NULL,
    features JSONB
);

CREATE INDEX IF NOT EXISTS idx_netflow_device_ts ON raw_netflow(device_id, ts);
CREATE INDEX IF NOT EXISTS idx_snmp_device_ts ON raw_snmp_metrics(device_id, ts);
CREATE INDEX IF NOT EXISTS idx_syslog_device_ts ON raw_syslog(device_id, ts);
CREATE INDEX IF NOT EXISTS idx_device_hourly ON device_hourly_metrics(device_id, hour_bucket);
CREATE INDEX IF NOT EXISTS idx_anomaly_device_ts ON anomaly_scores(device_id, ts);
