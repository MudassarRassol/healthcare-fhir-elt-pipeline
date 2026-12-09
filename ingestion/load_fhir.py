import os
import json
import glob
import logging
import psycopg2
from psycopg2.extras import Json
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

ALLOWED_RESOURCES = {
    "Patient": "raw.patient",
    "Encounter": "raw.encounter",
    "Condition": "raw.condition"
}

def load_fhir_files():
    db_url = os.getenv("NEON_DATABASE_URL")
    data_dir = os.getenv("DATA_DIR", "data/raw_sample")
    json_files = sorted(glob.glob(os.path.join(data_dir, "*.json")))

    if not json_files:
        logging.warning(f"No JSON files found in {data_dir}")
        return

    counts = {"Patient": 0, "Encounter": 0, "Condition": 0}
    invalid_files = 0

    conn = psycopg2.connect(db_url)
    cur = conn.cursor()

    try:
        for filepath in json_files:
            filename = os.path.basename(filepath)
            try:
                with open(filepath, "r", encoding="utf-8") as f:
                    bundle = json.load(f)
            except Exception as e:
                logging.error(f"Invalid JSON file {filename}: {e}")
                invalid_files += 1
                continue

            entries = bundle.get("entry", []) if bundle.get("resourceType") == "Bundle" else [{"resource": bundle}]

            for entry in entries:
                resource = entry.get("resource", {})
                res_type = resource.get("resourceType")
                res_id = resource.get("id")

                if res_type in ALLOWED_RESOURCES and res_id:
                    table_name = ALLOWED_RESOURCES[res_type]
                    upsert_sql = f"""
                        INSERT INTO {table_name} (resource_id, payload, source_file, ingested_at)
                        VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
                        ON CONFLICT (resource_id)
                        DO UPDATE SET
                            payload = EXCLUDED.payload,
                            source_file = EXCLUDED.source_file,
                            ingested_at = CURRENT_TIMESTAMP;
                    """
                    cur.execute(upsert_sql, (res_id, Json(resource), filename))
                    counts[res_type] += 1

        conn.commit()
        logging.info(f"Ingestion complete! Files processed: {len(json_files)} | Invalid files: {invalid_files}")
        logging.info(f"Upserted records -> Patient: {counts['Patient']}, Encounter: {counts['Encounter']}, Condition: {counts['Condition']}")

    except Exception as e:
        conn.rollback()
        logging.error(f"Database error during ingestion: {e}")
        raise
    finally:
        cur.close()
        conn.close()

if __name__ == "__main__":
    load_fhir_files()
