{{
  config(
    materialized='view',
  )
}}
-- Staging: SNMP metrics with basic cleaning
SELECT
    id,
    ts,
    device_id,
    interface_id,
    bytes_in,
    bytes_out,
    packets_in,
    packets_out,
    COALESCE(errors_in, 0) AS errors_in,
    COALESCE(errors_out, 0) AS errors_out,
    cpu_pct,
    memory_pct,
    bytes_in + bytes_out AS total_bytes
FROM {{ source('raw', 'raw_snmp_metrics') }}
WHERE device_id IS NOT NULL
  AND ts IS NOT NULL
