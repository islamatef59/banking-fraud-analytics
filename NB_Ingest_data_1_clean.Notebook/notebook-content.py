# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "a93fdddf-f2f6-4b97-9ede-0a31911e78d2",
# META       "default_lakehouse_name": "lh_banking_transactions",
# META       "default_lakehouse_workspace_id": "55d949cb-dda8-4e9a-b467-70a86a061a7b",
# META       "known_lakehouses": [
# META         {
# META           "id": "a93fdddf-f2f6-4b97-9ede-0a31911e78d2"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB_Ingest_data_1: Landing → Bronze
# 
# Reads one CSV from `Files/landing`, validates it, adds audit/governance columns and **appends** it to `bronze.bronze_transactions`.
# 
# **Pipeline parameters:** `file_name` (required), `job_run_id` (optional, auto-generated if empty)
# **Safeguards:** file exists · required columns present · not empty · null ratio ≤ 10% · same file is never loaded twice

# PARAMETERS CELL ********************

# ------------------------------------------------------------------------------
# PARAMETER DEFINITION
# - job_run_id : Unique identifier for tracking pipeline execution runs
# - file_name  : Target source file name for processing
# Note: Marked as parameter cell for dynamic runtime overriding
# ------------------------------------------------------------------------------

job_run_id = ""
file_name=""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Imports & config

# CELL ********************

import json
import uuid
from datetime import datetime, timezone

from notebookutils import mssparkutils
from pyspark.sql.functions import col, current_timestamp, input_file_name, lit

# ---------------- Config ----------------
SOURCE_FOLDER  = "Files/landing"
BRONZE_SCHEMA  = "bronze"
TABLE_NAME     = f"{BRONZE_SCHEMA}.bronze_transactions"
NULL_THRESHOLD = 0.10      # fail the load if more than 10% of rows miss amount/type
ALLOW_RELOAD   = False     # False = skip a file that was already loaded (prevents duplicate rows on retries)

REQUIRED_COLUMNS = [
    "step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
    "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud",
]
PII_COLUMNS = {                # column -> catalog comment
    "nameOrig": "PII: Customer Name",
    "nameDest": "PII: Recipient Name",
}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Validate parameters & landed file

# CELL ********************

# check wheter the pipline fetch the file_name from the landed area and get the pipline id automticaly
file_name = (file_name or "").strip()
if not file_name:
    raise ValueError("PARAMETER ERROR: 'file_name' is required.")

run_id = (job_run_id or "").strip() or (
    f"manual_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}_{uuid.uuid4().hex[:6]}"
)

source_file_path = f"{SOURCE_FOLDER}/{file_name}"

# Check the file has landed before spinning up heavy reads
landed_files = [f.name for f in mssparkutils.fs.ls(SOURCE_FOLDER)]
if file_name not in landed_files:
    raise FileNotFoundError(
        f"CRITICAL: Required landed file '{file_name}' not found in '{SOURCE_FOLDER}'. "
        f"Files present: {landed_files[:20]}"
    )

print(f"Run id : {run_id}")
print(f"Source : {source_file_path}")
print(f"Target : {TABLE_NAME}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Read & data-quality checks

# CELL ********************

# PERMISSIVE mode so bad rows do not instantly crash the load.
# cache(): the file is read for the checks AND for the write, so avoid parsing it twice.
df_raw = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("mode", "PERMISSIVE")
    .load(source_file_path)
    .cache()
)

# 1) Schema check: check weteher one of the required columns not exist in the cv landed files
missing_cols = [c for c in REQUIRED_COLUMNS if c not in df_raw.columns]
if missing_cols:
    raise Exception(f"DATA QUALITY FAILURE: {file_name} is missing required columns: {missing_cols}")

# 2) Empty file check
total_count = df_raw.count()
if total_count == 0:
    raise Exception(f"DATA QUALITY FAILURE: {file_name} is empty. Load aborted.")

# 3) Null ratio on critical columns
null_critical_count = df_raw.filter(col("amount").isNull() | col("type").isNull()).count()
null_ratio = null_critical_count / total_count

if null_ratio > NULL_THRESHOLD:
    raise Exception(
        f"DATA QUALITY FAILURE: {null_ratio*100:.2f}% nulls found in critical columns "
        "('amount'/'type'). Load aborted."
    )

print(f"Data Quality Passed: {null_ratio*100:.2f}% nulls detected across {total_count:,} rows.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Add audit metadata & write to Bronze
# Mode is **append** (Bronze keeps raw history). skips files that were already loaded, so a pipeline retry cannot duplicate data.

# CELL ********************

df_bronze = (
    df_raw
    .withColumn("ingestion_timestamp", current_timestamp())
    .withColumn("source_file", input_file_name())
    .withColumn("status", lit("New"))
    .withColumn("is_pii_flag", lit(True))
    .withColumn("job_run_id", lit(run_id))
)

# Idempotency guard: has this file already been loaded?
already_loaded = False
if spark.catalog.tableExists(TABLE_NAME):
    already_loaded = (
        spark.table(TABLE_NAME)
        .filter(col("source_file").endswith(f"/{file_name}"))
        .limit(1).count() > 0
    )

if already_loaded and not ALLOW_RELOAD:
    rows_loaded = 0
    load_status = "SKIPPED_ALREADY_LOADED"
    print(f"WARNING: '{file_name}' was already loaded into {TABLE_NAME}. Skipping (set ALLOW_RELOAD = True to force).")
else:
    # Best effort: the schema normally exists already, and the catalog call can fail in some lakehouses
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE_SCHEMA}")
    except Exception as e:
        print(f"Skipping schema creation (assuming '{BRONZE_SCHEMA}' exists): {str(e).splitlines()[0][:120]}")

    (
        df_bronze.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .partitionBy("type")
        .saveAsTable(TABLE_NAME)
    )
    rows_loaded = total_count
    load_status = "LOADED"
    print(f"Table '{TABLE_NAME}': appended {rows_loaded:,} rows.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Catalog PII columns & finish

# CELL ********************


for column, comment in PII_COLUMNS.items():
    try:
        spark.sql(f"ALTER TABLE {TABLE_NAME} ALTER COLUMN {column} COMMENT '{comment}'")
    except Exception as e:
        print(f"WARNING: could not set comment on {column}: {str(e).splitlines()[0][:120]}")

df_raw.unpersist()

result = {
    "status": load_status,
    "file_name": file_name,
    "job_run_id": run_id,
    "rows_read": total_count,
    "rows_loaded": rows_loaded,
    "null_ratio_pct": round(null_ratio * 100, 2),
    "table": TABLE_NAME,
}
print("Ingestion completed:", json.dumps(result))

# Return the summary to the calling pipeline (visible in the Notebook activity output)
mssparkutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
