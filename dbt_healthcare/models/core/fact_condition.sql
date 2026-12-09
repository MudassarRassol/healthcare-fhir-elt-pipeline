SELECT
    c.condition_id,
    c.patient_id,
    c.condition_code,
    c.coding_system,
    c.condition_name,
    c.recorded_date
FROM {{ ref('stg_conditions') }} c
