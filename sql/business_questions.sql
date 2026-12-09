-- 1. How many unique patients are registered?
SELECT COUNT(DISTINCT patient_id) AS unique_patients
FROM HEALTHCARE_DWH.CORE.DIM_PATIENT;

-- 2. How many encounters occur each day?
SELECT
    visit_date,
    total_encounters,
    unique_patients
FROM HEALTHCARE_DWH.ANALYTICS.AGG_DAILY_VISITS
ORDER BY visit_date DESC;

-- 3. What is the patient distribution by gender?
SELECT
    COALESCE(gender, 'unknown') AS gender,
    COUNT(*) AS patient_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS percentage
FROM HEALTHCARE_DWH.CORE.DIM_PATIENT
GROUP BY COALESCE(gender, 'unknown')
ORDER BY patient_count DESC;

-- 4. What are the five most common diagnosed conditions by distinct patient count?
SELECT
    coding_system,
    condition_code,
    condition_name,
    distinct_patients,
    total_diagnoses
FROM HEALTHCARE_DWH.ANALYTICS.AGG_COMMON_CONDITIONS
ORDER BY distinct_patients DESC, total_diagnoses DESC
LIMIT 5;

-- 5. What is the average duration of completed encounters with valid start and end timestamps?
SELECT
    COUNT(*) AS completed_encounters,
    ROUND(AVG(duration_minutes), 2) AS avg_duration_minutes,
    ROUND(AVG(duration_minutes) / 60.0, 2) AS avg_duration_hours
FROM HEALTHCARE_DWH.CORE.FACT_ENCOUNTER
WHERE status = 'finished'
  AND start_at IS NOT NULL
  AND end_at IS NOT NULL
  AND end_at >= start_at;
