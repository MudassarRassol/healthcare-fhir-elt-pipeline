SELECT
    patient_id,
    gender,
    birth_date,
    DATEDIFF('year', birth_date, CURRENT_DATE()) AS age_years,
    CASE
        WHEN DATEDIFF('year', birth_date, CURRENT_DATE()) < 18 THEN 'Pediatric (<18)'
        WHEN DATEDIFF('year', birth_date, CURRENT_DATE()) BETWEEN 18 AND 64 THEN 'Adult (18-64)'
        ELSE 'Senior (65+)'
    END AS age_group
FROM {{ ref('stg_patients') }}
