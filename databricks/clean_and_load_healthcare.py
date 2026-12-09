import os
import ssl
import pg8000.native
import pandas as pd
import snowflake.connector
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, ArrayType

# Neon PostgreSQL Config (Pure-Python pg8000 for ARM64 Serverless compatibility)
PG_CONFIG = {
    "host": os.environ["PG_HOST"],
    "port": 5432,
    "database": os.environ["PG_DB"],
    "user": os.environ["PG_USER"],
    "password": os.environ["PG_PASSWORD"],
    "ssl_context": ssl.create_default_context(),
}

# Snowflake Config
SF_CONFIG = {
    "user": os.environ["SNOWFLAKE_USER"],
    "password": os.environ["SNOWFLAKE_PASSWORD"],
    "account": os.environ["SNOWFLAKE_ACCOUNT"],
    "warehouse": os.environ["SNOWFLAKE_WAREHOUSE"],
    "database": os.environ["SNOWFLAKE_DATABASE"],
    "schema": "STAGING",
    "role": os.environ["SNOWFLAKE_ROLE"],
}

def read_pg_table(table_name):
    conn = pg8000.native.Connection(**PG_CONFIG)
    try:
        rows = conn.run(f"SELECT resource_id, payload::text AS payload, source_file FROM {table_name};")
        data = [{"resource_id": r[0], "payload": r[1], "source_file": r[2]} for r in rows]
        return spark.createDataFrame(data)
    finally:
        conn.close()
