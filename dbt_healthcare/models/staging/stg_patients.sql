SELECT
    TRIM(PATIENT_ID) AS patient_id,
    LOWER(TRIM(GENDER)) AS gender,
    TRY_TO_DATE(BIRTH_DATE) AS birth_date
FROM {{ source('healthcare_staging', 'SILVER_PATIENT') }}
WHERE PATIENT_ID IS NOT NULL
