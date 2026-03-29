{{
  config(
    materialized='view',
  )
}}
-- Staging: Syslog events with severity normalization
SELECT
    id,
    ts,
    device_id,
    severity,
    facility,
    message,
    source,
    CASE
        WHEN severity IN ('CRITICAL', 'ERROR') THEN 'high'
        WHEN severity = 'WARNING' THEN 'medium'
        ELSE 'low'
    END AS severity_tier
FROM {{ source('raw', 'raw_syslog') }}
WHERE device_id IS NOT NULL
  AND ts IS NOT NULL
