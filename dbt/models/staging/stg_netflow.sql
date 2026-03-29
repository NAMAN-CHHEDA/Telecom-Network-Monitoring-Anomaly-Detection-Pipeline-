{{
  config(
    materialized='view',
  )
}}
-- Staging: NetFlow records with basic cleaning
SELECT
    id,
    ts,
    device_id,
    src_ip,
    dst_ip,
    src_port,
    dst_port,
    protocol,
    bytes_sent,
    bytes_recv,
    packets_sent,
    packets_recv,
    duration_sec,
    COALESCE(bytes_sent, 0) + COALESCE(bytes_recv, 0) AS total_bytes
FROM {{ source('raw', 'raw_netflow') }}
WHERE device_id IS NOT NULL
  AND ts IS NOT NULL
