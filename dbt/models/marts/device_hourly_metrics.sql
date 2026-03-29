{{
  config(
    materialized='table',
    unique_key=['device_id', 'hour_bucket'],
  )
}}
-- Mart: Device-level hourly aggregations (unified from NetFlow + SNMP + Syslog)
WITH snmp_agg AS (
    SELECT
        device_id,
        date_trunc('hour', ts) AS hour_bucket,
        SUM(bytes_in) AS total_bytes_in,
        SUM(bytes_out) AS total_bytes_out,
        SUM(packets_in + packets_out) AS total_packets,
        SUM(errors_in + errors_out) AS total_errors,
        AVG(cpu_pct) AS avg_cpu_pct,
        AVG(memory_pct) AS avg_memory_pct
    FROM {{ ref('stg_snmp') }}
    GROUP BY 1, 2
),
flow_agg AS (
    SELECT
        device_id,
        date_trunc('hour', ts) AS hour_bucket,
        COUNT(*) AS flow_count
    FROM {{ ref('stg_netflow') }}
    GROUP BY 1, 2
),
event_agg AS (
    SELECT
        device_id,
        date_trunc('hour', ts) AS hour_bucket,
        COUNT(*) AS event_count
    FROM {{ ref('stg_syslog') }}
    GROUP BY 1, 2
)
SELECT
    COALESCE(s.device_id, f.device_id, e.device_id) AS device_id,
    COALESCE(s.hour_bucket, f.hour_bucket, e.hour_bucket) AS hour_bucket,
    COALESCE(s.total_bytes_in, 0) AS total_bytes_in,
    COALESCE(s.total_bytes_out, 0) AS total_bytes_out,
    COALESCE(s.total_packets, 0) AS total_packets,
    COALESCE(s.total_errors, 0) AS total_errors,
    COALESCE(s.avg_cpu_pct, 0) AS avg_cpu_pct,
    COALESCE(s.avg_memory_pct, 0) AS avg_memory_pct,
    COALESCE(f.flow_count, 0) AS flow_count,
    COALESCE(e.event_count, 0) AS event_count
FROM snmp_agg s
FULL OUTER JOIN flow_agg f
    ON s.device_id = f.device_id AND s.hour_bucket = f.hour_bucket
FULL OUTER JOIN event_agg e
    ON COALESCE(s.device_id, f.device_id) = e.device_id
   AND COALESCE(s.hour_bucket, f.hour_bucket) = e.hour_bucket
