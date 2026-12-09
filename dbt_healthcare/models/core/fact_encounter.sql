SELECT
    e.encounter_id,
    e.patient_id,
    e.status,
    e.start_at,
    e.end_at,
    CASE
        WHEN e.end_at IS NOT NULL THEN DATEDIFF('minute', e.start_at, e.end_at)
        ELSE NULL
    END AS duration_minutes,
    CASE
        WHEN e.end_at IS NULL THEN TRUE
        ELSE FALSE
    END AS is_ongoing,
    COUNT(c.condition_id) AS patient_total_conditions
FROM {{ ref('stg_encounters') }} e
LEFT JOIN {{ ref('stg_conditions') }} c
    ON e.patient_id = c.patient_id
GROUP BY
    e.encounter_id,
    e.patient_id,
    e.status,
    e.start_at,
    e.end_at
