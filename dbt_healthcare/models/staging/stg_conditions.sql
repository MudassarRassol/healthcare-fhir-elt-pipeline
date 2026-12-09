SELECT
    TRIM(CONDITION_ID) AS condition_id,
    TRIM(PATIENT_ID) AS patient_id,
    TRIM(CODING_SYSTEM) AS coding_system,
    TRIM(CONDITION_CODE) AS condition_code,
    TRIM(CONDITION_NAME) AS condition_name,
    TRY_TO_DATE(RECORDED_DATE) AS recorded_date
FROM {{ source('healthcare_staging', 'SILVER_CONDITION') }}
WHERE CONDITION_ID IS NOT NULL
