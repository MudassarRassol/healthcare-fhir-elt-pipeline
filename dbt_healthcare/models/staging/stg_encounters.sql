SELECT
    TRIM(ENCOUNTER_ID) AS encounter_id,
    TRIM(PATIENT_ID) AS patient_id,
    LOWER(TRIM(STATUS)) AS status,
    TRY_TO_TIMESTAMP_NTZ(START_AT) AS start_at,
    TRY_TO_TIMESTAMP_NTZ(END_AT) AS end_at
FROM {{ source('healthcare_staging', 'SILVER_ENCOUNTER') }}
WHERE ENCOUNTER_ID IS NOT NULL
