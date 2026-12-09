SELECT DISTINCT
    condition_code,
    MAX(coding_system) AS coding_system,
    MAX(condition_name) AS condition_name
FROM {{ ref('stg_conditions') }}
GROUP BY condition_code
