{{ config(schema='ANALYTICS', materialized='table') }}

SELECT
    DATE(start_at) AS visit_date,
    COUNT(encounter_id) AS total_encounters,
    COUNT(DISTINCT patient_id) AS unique_patients,
    ROUND(AVG(duration_minutes), 2) AS avg_duration_minutes
FROM {{ ref('fact_encounter') }}
WHERE start_at IS NOT NULL
GROUP BY DATE(start_at)
ORDER BY visit_date DESC
