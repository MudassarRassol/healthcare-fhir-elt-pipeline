{{ config(schema='ANALYTICS', materialized='table') }}

SELECT
    coding_system,
    condition_code,
    MAX(condition_name) AS condition_name,
    COUNT(condition_id) AS total_diagnoses,
    COUNT(DISTINCT patient_id) AS distinct_patients
FROM {{ ref('fact_condition') }}
GROUP BY coding_system, condition_code
ORDER BY distinct_patients DESC, total_diagnoses DESC
