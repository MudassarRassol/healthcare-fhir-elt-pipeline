SELECT
    encounter_id,
    start_at,
    end_at
FROM {{ ref('fact_encounter') }}
WHERE end_at IS NOT NULL
  AND end_at < start_at
