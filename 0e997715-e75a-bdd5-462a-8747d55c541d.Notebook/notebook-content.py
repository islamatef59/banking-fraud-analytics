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

# #### **Silver 03: Behavioral Enrichment and Silver Write**
# Runs notebook 02 (which runs 01) in the same session, adds behavioral, velocity and risk features per account, then upserts the result into `silver.silver_transactions`.
# 
# Features such as running totals and rolling averages need each account's full history, so the whole dataset is recomputed on every run and then **merged** on `transaction_sk`. Rerunning gives the same result and creates no duplicates.
# 
# **Pipeline: this is the only Silver activity.** Do not add separate activities for NB_SIL_01 / NB_SIL_02: this notebook already runs them.
# Base parameter: `job_run_id` = `@pipeline().RunId` (the same id the ingestion notebook receives).


# PARAMETERS CELL ********************

# ------------------------------------------------------------------------------
# PARAMETER DEFINITION (single entry point for the Silver chain: 03 -> 02 -> 01)
# - job_run_id : pipeline run id, passed as @pipeline().RunId; inherited by NB_SIL_02 / NB_SIL_01 via %run
# Marked as parameter cell so the pipeline can override it at runtime.
# ------------------------------------------------------------------------------
job_run_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run ./NB_SIL_02_Data_Integrity_Audit

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import Window
from pyspark.sql import functions as F

# ---------------- Config ----------------
INPUT_VIEW              = "v_audited_transactions"   # created by NB_SIL_02
HIGH_VELOCITY_TXNS_24H  = 3      # more than this many txns in 24h = High Velocity
SPIKE_RATIO_THRESHOLD   = 5      # amount > 5x the account's historical average = anomaly
DRAIN_RATIO_THRESHOLD   = 90     # amount > 90% of the old balance = drain event
NEW_ACCOUNT_MAX_TXNS    = 5      # first N transactions = New Account
AUDIT_FLAG_MIN_FAILURES = 2      # more than this many math failures = Flagged for Audit

REQUIRED_INPUT_COLS = ["transaction_sk", "nameOrig_hashed", "step", "type", "amount",
                       "oldBalanceOrg", "newBalanceOrig", "quality_tier", "hour_of_day"]

# ---------------- 1. Load audited data + fail-fast check ----------------
try:
    df_audited = spark.table(INPUT_VIEW)
except Exception:
    raise RuntimeError(f"View '{INPUT_VIEW}' not found. Run NB_SIL_02 first (the %run cell above).")

have    = {c.lower() for c in df_audited.columns}
missing = [c for c in REQUIRED_INPUT_COLS if c.lower() not in have]
if missing:
    raise ValueError(f"{INPUT_VIEW} is missing required columns: {missing}")

# Rows with a missing account ID would all fall into ONE huge window partition (skew + meaningless features).
# Give each of them its own key instead; Gold quarantines them anyway.
df_audited = df_audited.withColumn("_account_key",
    F.coalesce(F.col("nameOrig_hashed"), F.col("transaction_sk").cast("string")))

# Per-type statistics: computed once, then broadcast back (avoids a window over all rows of a type)
type_stats = df_audited.groupBy("type").agg(
    F.avg("amount").alias("avg_amount"),
    F.stddev("amount").alias("stddev_amount"),
)
df_prepared = df_audited.join(F.broadcast(type_stats), on="type", how="left")

# ---------------- 2. Windows ----------------
# Prepare windows to build new columns
account_history   = Window.partitionBy("_account_key").orderBy("step", "transaction_sk")
historical_window = account_history.rowsBetween(Window.unboundedPreceding, Window.currentRow)
sliding_window_10 = account_history.rowsBetween(-10, -1)                       # previous 10 txns, current excluded
velocity_window   = Window.partitionBy("_account_key").orderBy("step").rangeBetween(-23, 0)   # last 24 hours
global_rank_window = Window.partitionBy("type").orderBy(F.col("amount").desc())

# calculate drain value from the account 
outflow_pct = F.when(F.col("running_total_outflow") > 0,
                     F.round(F.col("amount") / F.col("running_total_outflow") * 100, 2))

# ---------------- 3. Features ----------------
df_silver = (df_prepared
    # --- Category and risk labels ---
    .withColumn("temporal_risk_bucket",
        F.when((F.col("hour_of_day") <= 4) | (F.col("hour_of_day") >= 23), "Late Night").otherwise("Standard Hours"))
    .withColumn("fund_direction",
        F.when(F.col("type").isin("CASH_OUT", "TRANSFER", "DEBIT"), "Outbound")
         .when(F.col("type").isin("CASH_IN", "PAYMENT"), "Inbound")
         .otherwise("Internal"))
    .withColumn("customer_segment",
        F.when(F.col("amount") > 500000, "Platinum").when(F.col("amount") > 100000, "Gold").otherwise("Standard"))
    .withColumn("type_risk_level",
        F.when(F.col("type").isin("TRANSFER", "CASH_OUT"), "High").otherwise("Low"))
    .withColumn("spark_app_id", F.lit(spark.sparkContext.applicationId))

    # --- Balance, timing and velocity ---
    .withColumn("balance_drain_ratio",
        F.when(F.col("oldBalanceOrg") > 0, F.col("amount") / F.col("oldBalanceOrg") * 100).otherwise(0))
    .withColumn("first_digit", F.substring(F.col("amount").cast("string"), 1, 1).cast("int"))
    .withColumn("prev_step", F.lag("step").over(account_history))
    .withColumn("prev_amount", F.lag("amount").over(account_history))
    .withColumn("hours_since_last_txn", F.col("step") - F.col("prev_step"))
    .withColumn("time_since_last_txn",  F.col("hours_since_last_txn"))                # duplicate name, kept for compatibility
    .withColumn("txns_last_24h", F.count("transaction_sk").over(velocity_window))
    .withColumn("txn_velocity_level",
        F.when(F.col("txns_last_24h") > HIGH_VELOCITY_TXNS_24H, "High Velocity").otherwise("Normal"))

    # --- Statistical and historical metrics ---
    .withColumn("z_score",                                                           # NULL when a type has no spread (stddev 0 or 1 row)
        F.when(F.col("stddev_amount") > 0, (F.col("amount") - F.col("avg_amount")) / F.col("stddev_amount")))
    .withColumn("running_total_outflow", F.sum("amount").over(historical_window))
    .withColumn("cumulative_outflow",    F.col("running_total_outflow"))             # duplicate name, kept for compatibility
    .withColumn("drainage_ratio",        outflow_pct)
    .withColumn("pct_of_total_outflow",  outflow_pct)                                # duplicate name, kept for compatibility
    .withColumn("historical_avg_amount", F.avg("amount").over(historical_window))
    .withColumn("avg_historical_amount", F.col("historical_avg_amount"))             # duplicate name, kept for compatibility
    .withColumn("avg_last_10_txns",      F.avg("amount").over(sliding_window_10))

    # --- Behavioral flags ---
    .withColumn("behavioral_spike_ratio",
        F.when(F.col("historical_avg_amount") > 0, F.col("amount") / F.col("historical_avg_amount")).otherwise(1))
    .withColumn("behavioral_anomaly",
        F.when(F.col("behavioral_spike_ratio") > SPIKE_RATIO_THRESHOLD, "Abnormal").otherwise("Normal"))
    .withColumn("is_behavioral_anomaly",
        F.when(F.col("behavioral_spike_ratio") > SPIKE_RATIO_THRESHOLD, 1).otherwise(0))
    .withColumn("is_round_number", F.when(F.col("amount") % 100 == 0, 1).otherwise(0))
    .withColumn("is_drain_event",  F.when(F.col("balance_drain_ratio") > DRAIN_RATIO_THRESHOLD, 1).otherwise(0))

    # --- Ranking and account history ---
    .withColumn("rank_in_type", F.rank().over(global_rank_window))
    .withColumn("transaction_rank_history", F.row_number().over(account_history))
    .withColumn("action_rank", F.col("transaction_rank_history"))                    # duplicate name, kept for compatibility
    .withColumn("is_first_action", F.when(F.col("action_rank") == 1, 1).otherwise(0))
    .withColumn("account_activity",
        F.when(F.col("transaction_rank_history") <= NEW_ACCOUNT_MAX_TXNS, "New Account").otherwise("Established Account"))

    # --- Integrity (uses the tier from NB_SIL_02, so the rule lives in one place) ---
    .withColumn("is_math_correct", F.when(F.col("quality_tier") == "A_PERFECT_LEDGER", 1).otherwise(0))
    .withColumn("cumulative_integrity_failures", F.sum(1 - F.col("is_math_correct")).over(historical_window))
    .withColumn("account_audit_status",
        F.when(F.col("cumulative_integrity_failures") > AUDIT_FLAG_MIN_FAILURES, "Flagged for Audit").otherwise("Clean"))
    .drop("_account_key")
)

# Columns the Gold notebook relies on must exist before we write anything
GOLD_NEEDS = ["transaction_sk", "type", "type_risk_level", "txn_category_risk", "fund_direction", "z_score", "nameOrig_hashed"]
lost = [c for c in GOLD_NEEDS if c not in df_silver.columns]
if lost:
    raise ValueError(f"df_silver is missing columns needed by Gold: {lost}")

print(f"Features built: {len(df_silver.columns)} columns (no action run yet, the write cell executes the plan).")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F

# ---------------- Config ----------------
TARGET_SCHEMA = "silver"
TARGET_TABLE  = f"{TARGET_SCHEMA}.silver_transactions"
MERGE_KEY     = "transaction_sk"
RUN_OPTIMIZE  = True

# Lets MERGE add columns that exist in the new data but not yet in the table
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

try:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA}")
except Exception as e:
    print("Skipping schema creation (assuming it exists):", str(e).splitlines()[0][:120])

if MERGE_KEY not in df_silver.columns:
    raise ValueError(f"'{MERGE_KEY}' is missing from df_silver; it is created in NB_SIL_01.")

# ---------------- 1. One row per key ----------------
# MERGE fails if two source rows match the same target row, so keep one row per transaction_sk
# (latest ingested wins; the order is fixed so reruns pick the same row).
dedup_window = Window.partitionBy(MERGE_KEY).orderBy(F.col("ingestion_timestamp").desc(), F.col("source_file").desc())
df_ranked = df_silver.withColumn("_rn", F.row_number().over(dedup_window)).persist(StorageLevel.MEMORY_AND_DISK)

rows_in      = df_ranked.count()
dups_removed = df_ranked.filter(F.col("_rn") > 1).count()
df_to_write  = df_ranked.filter(F.col("_rn") == 1).drop("_rn")
print(f"Rows computed: {rows_in:,} | duplicate {MERGE_KEY} rows removed: {dups_removed:,} | rows to write: {rows_in - dups_removed:,}")

# ---------------- 2. Upsert ----------------
def is_delta_table(name):
    if not spark.catalog.tableExists(name):
        return False
    try:
        return spark.sql(f"DESCRIBE DETAIL {name}").collect()[0]["format"] == "delta"
    except Exception:
        return False

try:
    if is_delta_table(TARGET_TABLE):
        print(f"--> Delta table found. MERGE into {TARGET_TABLE} on {MERGE_KEY} ...")
        target = DeltaTable.forName(spark, TARGET_TABLE)
        (target.alias("t")
            .merge(df_to_write.alias("s"), f"t.{MERGE_KEY} = s.{MERGE_KEY}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
        m = target.history(1).select("operationMetrics").first()["operationMetrics"]
        print(f"Merge done | inserted: {m.get('numTargetRowsInserted', '?')} | updated: {m.get('numTargetRowsUpdated', '?')}")
    else:
        print(f"--> {TARGET_TABLE} not found (or not Delta). Creating it as a Delta table ...")
        (df_to_write.write.format("delta").mode("overwrite")
            .option("overwriteSchema", "true").saveAsTable(TARGET_TABLE))
        print(f"Initial load done: {TARGET_TABLE}")
except Exception as e:
    # Fail the run. Printing the error and carrying on would report SUCCESS even though nothing was written.
    print(f"CRITICAL: could not write {TARGET_TABLE}: {str(e).splitlines()[0][:300]}")
    raise
finally:
    df_ranked.unpersist()

# ---------------- 3. Layout and metadata ----------------
if RUN_OPTIMIZE:
    print(f"--> Optimizing {TARGET_TABLE} ...")
    spark.sql(f"OPTIMIZE {TARGET_TABLE} ZORDER BY (step)")

spark.sql(f"""
    ALTER TABLE {TARGET_TABLE} SET TBLPROPERTIES (
        'comment'      = 'Refined banking transactions with PII masking and risk scoring',
        'project'      = 'Banking Analytics 2026',
        'data_owner'   = 'Data Engineering Team',
        'table_status' = 'Production'
    )
""")

print("Silver materialization complete.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
from notebookutils import mssparkutils

result = {
    "status": "SUCCESS",
    "job_run_id": run_id,
    "table": TARGET_TABLE,
    "rows_computed": rows_in,
    "duplicate_sk_removed": dups_removed,
    "rows_written": rows_in - dups_removed,
}
print("Silver completed:", json.dumps(result))
# Return the summary to the calling pipeline (visible in the Notebook activity output)
mssparkutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
