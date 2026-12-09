**End-to-End Healthcare FHIR ELT Pipeline (Medallion Architecture)**  
An end-to-end cloud data engineering pipeline that ingests **Synthea FHIR R4 JSON** clinical bundles, stores raw payloads in **Neon Serverless PostgreSQL (Bronze)**, cleans and quarantines malformed records in **Databricks Serverless (Silver)**, loads staged tables into **Snowflake**, and transforms them into an analytics-ready **Star Schema** using **dbt Core**.  
  
---  
**Architecture Overview**  
```  
[Synthea FHIR R4 JSON Bundles (Local)]  
                │  
                ▼  Python Ingestion (ingestion/load_fhir.py)  
 [Neon Serverless PostgreSQL — BRONZE LAYER (raw schema)]  
                │  
                ▼  PySpark + pg8000 (databricks/clean_and_load_healthcare.py)  
 [Databricks Delta Lake — SILVER LAYER (healthcare_silver + Quarantine)]  
                │  
                ▼  Snowflake Python Connector (Direct Parameterized SQL Insert)  
 [Snowflake Data Warehouse — STAGING LAYER (HEALTHCARE_DWH.STAGING)]  
                │  
                ▼  dbt Core (dbt_healthcare)  
 [Snowflake Data Warehouse — GOLD LAYER (HEALTHCARE_DWH.CORE Star Schema)]  
   
```  
## **Tech Stack**  
  
|  |  |  |  
| - | - | - |  
| **Layer** |  **Technology** |  **Purpose** |  
| **Source Data** |  Synthea FHIR R4 JSON |  25 synthetic patient bundles (Patient, Encounter, Condition) |  
| **Ingestion** |  Python 3, psycopg2, python-dotenv |  Parses FHIR entry\[\] arrays and performs idempotent upserts |  
| **Bronze Storage** |  Neon Serverless PostgreSQL |  Stores raw JSONB payloads with source lineage (source_file) |  
| **Silver Processing** |  Databricks Serverless (PySpark), Delta Lake, pg8000 |  Flattens nested JSON, normalizes UUID references, isolates bad records |  
| **Data Warehouse** |  Snowflake (HEALTHCARE_DWH) |  Separates STAGING, CORE, and ANALYTICS schemas |  
| **Transformation & QA** |  dbt Core (dbt-snowflake) |  Builds Star Schema models and runs automated data quality tests |  
  
##    
## **Repository Structure**  
Plaintext  
healthcare-fhir-elt-pipeline/  
├── ingestion/  
│   └── load_fhir.py                      # Idempotent FHIR JSON -> Neon PostgreSQL loader  
├── sql/  
│   └── postgres_setup.sql                # Neon Bronze schema & table DDL  
├── databricks/  
│   └── clean_and_load_healthcare.py      # PySpark Silver cleaning, Quarantine & Snowflake export  
├── dbt_healthcare/  
│   ├── dbt_project.yml                   # dbt project configuration  
│   ├── macros/  
│   │   └── generate_schema_name.sql      # Custom schema routing (STAGING / CORE)  
│   └── models/  
│       ├── staging/  
│       │   ├── sources.yml               # Snowflake STAGING source definitions  
│       │   ├── stg_patients.sql          # Type-casted patient view  
│       │   ├── stg_encounters.sql        # Type-casted encounter view  
│       │   └── stg_conditions.sql        # Type-casted condition view  
│       └── core/  
│           ├── schema.yml                # Primary key & foreign key dbt tests  
│           ├── dim_patient.sql           # Patient dimension with calculated age_group  
│           ├── dim_condition.sql         # Unique diagnosis dimension  
│           └── fact_encounter.sql        # Encounter fact table with visit duration metrics  
├── .env.example                          # Environment variable template  
├── .gitignore                            # Excludes secrets, virtualenvs, and dbt build artifacts  
└── README.md                             # Project documentation  
## **Data Pipeline Stages & Engineering Decisions**  
### **1. Bronze Layer — Raw Ingestion (Neon PostgreSQL)**  
- **Tables & Volumes:** raw.patient (25 rows), raw.encounter (1,001 rows), raw.condition (599 rows).  
- **Idempotency:** Uses INSERT ... ON CONFLICT (resource_id) DO UPDATE so re-running the ingestion script safely updates existing records without creating duplicates.  
- **Auditability:** Preserves the complete raw FHIR payload in a JSONB column alongside source_file and ingested_at timestamps.  
### **2. Silver Layer — Cleaning & Quarantine (Databricks Delta Lake)**  
- **Nested JSON Flattening:** Extracts clinical attributes from nested FHIR structures (e.g., code.coding\[0\].code, period.start, subject.reference).  
- **Reference Normalization:** Strips urn:uuid: and Patient/ prefixes from foreign keys so encounters and conditions join cleanly to patient_id.  
- **Quarantine Pattern:** Rather than dropping bad records silently, rows with missing primary/foreign keys, future birth dates, or invalid timestamps (end_at < start_at) are routed to quarantine_patient, quarantine_encounter, and quarantine_condition Delta tables with an explicit quarantine_reason.  
- **ARM64 Serverless Driver Fix:** Replaced C-compiled psycopg2-binary (which triggered SIGABRT kernel crashes on Databricks Serverless ARM64) with pure-Python pg8000.  
- **Snowflake Staging Sync:** Bypassed Serverless S3 stage upload restrictions (os error 104) and Spark Connect PlanMetrics serialization issues by converting clean DataFrames and executing parameterized SQL INSERT batches directly via snowflake-connector-python.  
   
### **3. Staging & Gold Layer — Dimensional Modeling (Snowflake + dbt Core)**  
- **Staging Views (HEALTHCARE_DWH.STAGING):** stg_patients, stg_encounters, and stg_conditions cast raw VARCHAR columns into DATE and TIMESTAMP_NTZ types using TRY_TO_DATE and TRY_TO_TIMESTAMP_NTZ.  
- **Star Schema (HEALTHCARE_DWH.CORE):**  
  - dim_patient: Patient demographics with derived age_years and age_group (Pediatric (<18), Adult (18-64), Senior (65+)).  
  - dim_condition: Deduplicated medical condition catalog (condition_code, coding_system, condition_name).  
  - fact_encounter: Visit-level fact table calculating duration_minutes, is_ongoing flag, and patient_total_conditions.  
- **Automated Data Quality Tests (8/8 Passing):**  
  - unique and not_null enforced on dim_patient.patient_id, dim_condition.condition_code, and fact_encounter.encounter_id.  
  - relationships referential integrity test verifying every fact_encounter.patient_id maps to a valid dim_patient.patient_id.  
##    
## **Setup & Execution**  
### **1. Clone & Configure Environment**  
Bash  
git clone \[https://github.com/MudassarRassol/healthcare-fhir-elt-pipeline.git\](https://github.com/MudassarRassol/healthcare-fhir-elt-pipeline.git) cd healthcare-fhir-elt-pipeline python3 -m venv venv source venv/bin/activate pip install psycopg2-binary python-dotenv dbt-snowflake cp .env.example .env  
### **2. Initialize Bronze Schema & Load FHIR Data**  
Bash  
psql "\$NEON_DATABASE_URL" -f sql/postgres_setup.sql python ingestion/load_fhir.py  
### **3. Run Databricks Silver Transformation**  
- Execute databricks/clean_and_load_healthcare.py in Databricks to populate healthcare_silver.\* Delta tables and sync SILVER\_\* tables to HEALTHCARE_DWH.STAGING.  
### **4. Build & Test dbt Models**  
Bash  
cd dbt_healthcare dbt debug dbt run dbt test  
##    
##    
##    
##    
## **Sample Analytical Queries (HEALTHCARE_DWH.CORE)**  
SQL  
\-- Encounters & Average Visit Duration by Age Group and Gender SELECT     p.age_group,     p.gender,     COUNT(f.encounter_id) AS total_encounters,     ROUND(AVG(f.duration_minutes), 1) AS avg_visit_minutes,     SUM(CASE WHEN f.is_ongoing THEN 1 ELSE 0 END) AS ongoing_encounters FROM HEALTHCARE_DWH.CORE.FACT_ENCOUNTER f JOIN HEALTHCARE_DWH.CORE.DIM_PATIENT p     ON f.patient_id = p.patient_id GROUP BY p.age_group, p.gender ORDER BY total_encounters DESC;  
   
