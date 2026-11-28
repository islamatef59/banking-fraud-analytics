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

# # NB_Gold_01: Gold Layer (Star Schema, Quality Gates, Feature Store)
# 
# **Flow:** Silver → enrich → integrity quarantine → logical flags → math sanity → dimensions → fact → optimize → aggregate → feature store → quality audit
# 
# | Section | Output tables |
# |---|---|
# | 0. Config | – |
# | 1. Time dimension | `gold.dim_date` |
# | 2. Enrich Silver | – |
# | 3. Quality gates | `gold.quarantine_integrity_failures`, `gold.audit_math_failures` |
# | 4. Dimensions | `gold.dim_transaction_type`, `gold.dim_account` (SCD2) |
# | 5. Fact | `gold.fact_transactions` |
# | 6. Serving | `gold.agg_daily_fraud`, `gold.fs_account_features` |
# | 7. Audit | reconciliation + referential integrity report |
# 
# Run top to bottom. Set `FULL_REFRESH = False` after the first successful run so SCD2 history is preserved.

# MARKDOWN ********************

# ## 0. Config & helpers

# PARAMETERS CELL ********************

# PARAMETERS (toggle this cell as a parameter cell)
# Set to True only for a deliberate rebuild. and wipes SCD2 history in gold.dim_account.
FORCE_FULL_REFRESH = False
# Pipeline run id (@pipeline().RunId): same id as Bronze and Silver, so one run can be traced end to end.
# Empty = manual run, a timestamp id is generated below.
job_run_id = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import pyspark.sql.functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import datetime, timezone

# ---------------- Config ----------------
SILVER_TABLE  = "silver.silver_transactions"
START_DATE    = "2025-01-01"   # timestamp of step 1
TOTAL_STEPS   = 744            # 31 days x 24 hours

GOLD_TABLES = [
    "gold.fact_transactions", "gold.dim_account", "gold.dim_transaction_type", "gold.dim_date",
    "gold.agg_daily_fraud", "gold.fs_account_features",
    "gold.quarantine_integrity_failures", "gold.audit_math_failures",
]

# One timestamp per run so every key/date generated in this run is identical and reproducible
LOAD_TS     = datetime.now(timezone.utc).replace(tzinfo=None)  # naive UTC
LOAD_TS_STR = LOAD_TS.strftime("%Y-%m-%d %H:%M:%S")
RUN_ID      = (job_run_id or "").strip() or LOAD_TS.strftime("%Y%m%d%H%M%S")   # pipeline RunId when provided

# ---------------- Shared helpers (single source of truth for keys) ----------------
def table_exists(name):
    return spark.catalog.tableExists(name)

def write_run_scoped(df, table):
    """Append-style audit tables, but safe to retry: a rerun of the same run_id replaces its own rows instead of duplicating them."""
    w = df.write.format("delta").option("mergeSchema", "true").mode("overwrite")
    if table_exists(table):
        w = w.option("replaceWhere", f"run_id = '{RUN_ID}'")
    w.saveAsTable(table)

def step_to_timestamp(step_col):
    """step 1 = START_DATE 00:00, +1 hour per step. Used by BOTH dim_date and the fact table."""
    return F.to_timestamp(F.lit(START_DATE)) + ((step_col - 1) * 3600).cast("interval second")

def txn_type_sk_expr():
    """Surrogate key for dim_transaction_type. Used by BOTH the dimension and the fact table."""
    return F.md5(F.concat_ws("||",
        F.coalesce(F.col("type"), F.lit("")),
        F.coalesce(F.col("type_risk_level"), F.lit("")),
        F.coalesce(F.col("txn_category_risk"), F.lit("")),
        F.coalesce(F.col("fund_direction"), F.lit("")),
    ))

# ---------------- Setup ----------------
try:
    spark.sql("CREATE SCHEMA IF NOT EXISTS gold")
except Exception as e:
    print("Skipping schema creation (assuming 'gold' already exists):", str(e).splitlines()[0][:120])

# Rebuild automatically on the very first run (no fact table yet),
# or when explicitly forced through the parameter. Otherwise run incrementally.
FIRST_RUN    = not table_exists("gold.fact_transactions")
FULL_REFRESH = bool(FORCE_FULL_REFRESH) or FIRST_RUN

print(f"FIRST_RUN={FIRST_RUN} | FORCE_FULL_REFRESH={FORCE_FULL_REFRESH} | FULL_REFRESH={FULL_REFRESH}")

if FULL_REFRESH:
    for t in GOLD_TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    print("FULL_REFRESH: all gold tables dropped.")
else:
    print("Incremental mode: existing gold tables kept.")

print(f"Run {RUN_ID} started at {LOAD_TS_STR}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Time dimension (`gold.dim_date`)
# One row per hourly simulation step. Built once and fully overwritten (cheap and deterministic).

# CELL ********************

def generate_dim_time_step(total_steps=TOTAL_STEPS):
    df = (spark.range(1, total_steps + 1)
               .withColumnRenamed("id", "step")
               .withColumn("timestamp", step_to_timestamp(F.col("step"))))

    return df.select(
        F.md5(F.col("step").cast("string")).alias("step_sk"),
        F.col("step").cast("int"),
        F.to_date("timestamp").alias("calendar_date"),
        F.date_format("timestamp", "EEEE").alias("day_name"),
        F.dayofweek("timestamp").cast("bigint").alias("day_of_week"),
        F.hour("timestamp").alias("hour_of_day"),
        F.when((F.hour("timestamp") >= 0) & (F.hour("timestamp") <= 6), "High Risk")
         .when(F.hour("timestamp") >= 22, "High Risk")
         .otherwise("Low Risk").alias("temporal_risk_bucket"),
    )

(generate_dim_time_step().write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("gold.dim_date"))

print("gold.dim_date created.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Enrich Silver
# Adds deterministic keys and `day_of_week`. `day_of_week` is derived from the **same** step→timestamp logic as `dim_date`, so the fact and the dimension always agree.
# 
# `account_sk` is **not** created here. It is looked up from `dim_account` (SCD2) when the fact is built.

# CELL ********************

df_silver = spark.table(SILVER_TABLE)

df_enriched = (
    df_silver
    .withColumn("day_of_week", F.dayofweek(step_to_timestamp(F.col("step"))).cast("bigint"))
    .withColumn("transaction_sk", F.md5(F.concat_ws("||",
        F.col("nameOrig_hashed"),
        F.col("step").cast("string"),
        F.col("amount").cast("string"),
        F.col("type"))))
    .withColumn("txn_type_sk", txn_type_sk_expr())
    .withColumn("step_sk", F.md5(F.col("step").cast("string")))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Quality gates
# 1. **Integrity gate:** bad rows go to quarantine (never silently dropped)
# 2. **Logical flags:** business-rule warnings kept on the row
# 3. **Math sanity gate:** corrupted statistical values go to an audit table

# CELL ********************

# 3.1 Integrity gate -------------------------------------------------------
# NULL amounts are checked explicitly: a NULL comparison would otherwise make the row
# match NEITHER the filter nor its negation, and the row would vanish silently.
integrity_filter = (
    F.col("transaction_sk").isNotNull()
    & F.col("nameOrig_hashed").isNotNull()
    & F.col("amount").isNotNull()
    & (F.col("amount") > 0)
)

df_integrity_ok = df_enriched.filter(integrity_filter)

df_quarantine = (
    df_enriched.filter(~integrity_filter)
    .withColumn("quarantine_reason",
        F.when(F.col("transaction_sk").isNull(), "Missing Surrogate Key")
         .when(F.col("nameOrig_hashed").isNull(), "Missing Originator Identity")
         .when(F.col("amount").isNull(), "Missing Amount")
         .when(F.col("amount") <= 0, "Negative or Zero Amount")
         .otherwise("Other Integrity Failure"))
    .withColumn("run_id", F.lit(RUN_ID))
)

write_run_scoped(df_quarantine, "gold.quarantine_integrity_failures")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 3.2 Logical financial flags ------------------------------------------------
balance_increase_on_transfer = (F.col("type") == "TRANSFER") & (F.col("newbalanceOrig") > F.col("oldbalanceOrg"))
step_out_of_bounds           = (F.col("step") < 1) | (F.col("step") > 1000)

df_audited = (
    df_integrity_ok
    .withColumn("has_logical_error",
        F.when(balance_increase_on_transfer | step_out_of_bounds, 1).otherwise(0))
    .withColumn("audit_note", F.concat_ws(" | ",
        F.when(balance_increase_on_transfer, "WARN: Balance increased during Transfer"),
        F.when(step_out_of_bounds, "WARN: Step value outside simulation bounds")))
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 3.3 Mathematical sanity gate ------------------------------------------------
# filter records that exceed z_score more than 50 and throw it in audit_math_failures
df_sanitized = (
    df_audited
    .withColumn("is_mathematically_sane",
        F.when(F.col("z_score").isNotNull() & (F.abs(F.col("z_score")) <= 50), 1).otherwise(0))
    .withColumn("risk_score_out_of_bounds",
        F.when((F.col("risk_score") < 0) | (F.col("risk_score") > 100), 1).otherwise(0))
)

df_gold_clean = df_sanitized.filter(F.col("is_mathematically_sane") == 1)

df_math_errors = (
    df_sanitized.filter(F.col("is_mathematically_sane") == 0)
    .withColumn("math_failure_reason",
        F.when(F.col("z_score").isNull(), "Null z_score").otherwise("abs(z_score) > 50"))
    .withColumn("run_id", F.lit(RUN_ID))
)

write_run_scoped(df_math_errors, "gold.audit_math_failures")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Dimensions
# 
# ### 4.1 `dim_transaction_type` (insert-only / SCD Type 0)
# Key = hash of `type + risk attributes`, produced by the same `txn_type_sk_expr()` the fact uses. Created from the DataFrame schema on first run (no hard-coded DDL).

# CELL ********************

new_txn_types = (
    df_silver.select("type", "type_risk_level", "txn_category_risk", "fund_direction")
    .distinct()
    .withColumn("txn_type_sk", txn_type_sk_expr())
    .withColumn("last_updated", F.lit(LOAD_TS).cast("timestamp"))
    .select("txn_type_sk", "type", "type_risk_level", "txn_category_risk", "fund_direction", "last_updated")
)

if not table_exists("gold.dim_transaction_type"):
    new_txn_types.limit(0).write.format("delta").saveAsTable("gold.dim_transaction_type")

(DeltaTable.forName(spark, "gold.dim_transaction_type").alias("target")
    .merge(new_txn_types.alias("source"), "target.txn_type_sk = source.txn_type_sk")
    .whenNotMatchedInsertAll()
    .execute())

print("gold.dim_transaction_type updated.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 4.2 `dim_account` (SCD Type 2)
# One **atomic** MERGE. Changed accounts appear twice in the merge source:
# - `merge_key = nameOrig_hashed` → matches the current row → **expire** it
# - `merge_key = NULL` → never matches → **insert** the new version
# 
# New accounts only get the insert row. Re-running with no changes inserts nothing (idempotent). `account_sk` is deterministic within a run: `md5(account || load timestamp)`.

# CELL ********************

# Partition accounts by nameOrig_hashed and order them by setp and id to fetch the last row 
w = Window.partitionBy("nameOrig_hashed").orderBy(
    F.col("step").desc_nulls_last(),
    F.monotonically_increasing_id().desc())

new_account_states = (
    df_silver.filter(F.col("nameOrig_hashed").isNotNull())
    .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")
    .select("nameOrig_hashed", "customer_segment", "account_activity", "account_audit_status")
)

DIM_ACCOUNT_COLS = ["account_sk", "nameOrig_hashed", "customer_segment", "account_activity",
                    "account_audit_status", "is_current", "start_date", "end_date"]

def to_dim_account_rows(df, *extra_cols):
    return df.select(
        *extra_cols,
        F.md5(F.concat_ws("||", F.col("nameOrig_hashed"), F.lit(LOAD_TS_STR))).alias("account_sk"),
        "nameOrig_hashed", "customer_segment", "account_activity", "account_audit_status",
        F.lit(True).alias("is_current"),
        F.lit(LOAD_TS).cast("timestamp").alias("start_date"),
        F.lit(None).cast("timestamp").alias("end_date"),
    )

# First run: create an empty table using the real column types
if not table_exists("gold.dim_account"):
    to_dim_account_rows(new_account_states).limit(0).write.format("delta").saveAsTable("gold.dim_account")

# Compare incoming state with the current version (null-safe)
current_rows = spark.table("gold.dim_account").filter("is_current = true")

staged = (
    new_account_states.alias("u")
    .join(current_rows.alias("t"), "nameOrig_hashed", "left")
    .select(
        F.col("nameOrig_hashed"),
        F.col("u.customer_segment").alias("customer_segment"),
        F.col("u.account_activity").alias("account_activity"),
        F.col("u.account_audit_status").alias("account_audit_status"),
        F.col("t.account_sk").isNotNull().alias("is_existing"),
        (
            F.col("t.account_sk").isNotNull() & (
                ~F.col("u.customer_segment").eqNullSafe(F.col("t.customer_segment")) |
                ~F.col("u.account_activity").eqNullSafe(F.col("t.account_activity")) |
                ~F.col("u.account_audit_status").eqNullSafe(F.col("t.account_audit_status"))
            )
        ).alias("attr_changed"),
    )
)

expire_rows = staged.filter("attr_changed").withColumn("merge_key", F.col("nameOrig_hashed"))
insert_rows = (staged.filter("attr_changed OR NOT is_existing")
               .withColumn("merge_key", F.lit(None).cast("string")))

merge_source = to_dim_account_rows(expire_rows.unionByName(insert_rows), "merge_key")

(DeltaTable.forName(spark, "gold.dim_account").alias("target")
    .merge(merge_source.alias("source"),
           "target.nameOrig_hashed = source.merge_key AND target.is_current = true")
    .whenMatchedUpdate(set={"is_current": "false", "end_date": "source.start_date"})
    .whenNotMatchedInsert(values={c: f"source.{c}" for c in DIM_ACCOUNT_COLS})
    .execute())

print("SCD Type 2 processing completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Health check: at most ONE active version per account. Self-heals if violated.
has_duplicates = spark.sql("""
    SELECT 1 FROM gold.dim_account
    WHERE is_current = true
    GROUP BY nameOrig_hashed HAVING COUNT(*) > 1 LIMIT 1
""").count() > 0

if has_duplicates:
    print("Duplicate active records detected. Running cleanup...")
    spark.sql("""
        MERGE INTO gold.dim_account AS target
        USING (
            SELECT account_sk FROM (
                SELECT account_sk,
                       ROW_NUMBER() OVER (PARTITION BY nameOrig_hashed
                                          ORDER BY start_date DESC, account_sk DESC) AS rn
                FROM gold.dim_account WHERE is_current = true
            ) WHERE rn > 1
        ) AS dups
        ON target.account_sk = dups.account_sk
        WHEN MATCHED THEN UPDATE SET target.is_current = false, target.end_date = current_timestamp()
    """)
    print("Cleanup done.")
else:
    print("dim_account healthy: no duplicate active records.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Fact table (`gold.fact_transactions`)
# - `account_sk` is looked up from the **current** `dim_account` version
# - Deduplicated on `transaction_sk` (a MERGE fails if the source has duplicate keys)
# - First run creates the table partitioned by `day_of_week`; later runs MERGE (upsert) with partition pruning

# CELL ********************

dim_acc_current = (spark.table("gold.dim_account")
                   .filter("is_current = true")
                   .select("nameOrig_hashed", "account_sk"))

FACT_COLS = [
    # Keys
    "transaction_sk", "nameOrig_hashed", "account_sk", "txn_type_sk", "step_sk",
    # Measures
    "amount", "oldbalanceOrg", "newbalanceOrig", "risk_score", "day_of_week",
    "balance_drain_ratio", "z_score",
    # Audit & behavioral flags
    "isFraud", "is_behavioral_anomaly", "is_first_action", "is_round_number",
    "is_drain_event", "has_logical_error", "risk_score_out_of_bounds", "audit_note",
]

fact_candidates = (df_gold_clean
    .join(dim_acc_current, "nameOrig_hashed", "left")
    .select(*FACT_COLS))

# Stats BEFORE dedup (used by the reconciliation in section 7)
_s = fact_candidates.agg(F.count("*").alias("cnt"), F.coalesce(F.sum("amount"), F.lit(0.0)).alias("amt")).first()
fact_before_cnt, fact_before_amt = _s["cnt"], float(_s["amt"])

fact_transactions = fact_candidates.dropDuplicates(["transaction_sk"])

if not table_exists("gold.fact_transactions"):
    (fact_transactions.write.format("delta")
        .partitionBy("day_of_week")
        .saveAsTable("gold.fact_transactions"))
    print("gold.fact_transactions created.")
else:
    (DeltaTable.forName(spark, "gold.fact_transactions").alias("target")
        .merge(fact_transactions.alias("updates"),
               "target.transaction_sk = updates.transaction_sk AND target.day_of_week = updates.day_of_week")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
    print("gold.fact_transactions upserted.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Table maintenance
spark.sql("OPTIMIZE gold.fact_transactions ZORDER BY (nameOrig_hashed, transaction_sk)")
spark.sql("OPTIMIZE gold.dim_account ZORDER BY (nameOrig_hashed)")
spark.sql("VACUUM gold.fact_transactions RETAIN 168 HOURS")   # keeps 7 days of time travel
print("Gold star schema deployed and optimized.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Serving layer
# ### 6.1 Aggregate: daily fraud summary

# CELL ********************

df_daily_fraud_summary = spark.sql("""
    SELECT
        d.day_of_week,
        d.day_name,
        t.type_risk_level,
        SUM(f.amount)                                  AS total_amount,
        COUNT(CASE WHEN f.isFraud = 1 THEN 1 END)      AS fraud_count,
        COUNT(*)                                       AS txn_count
    FROM gold.fact_transactions f
    JOIN gold.dim_date d             ON f.step_sk     = d.step_sk
    JOIN gold.dim_transaction_type t ON f.txn_type_sk = t.txn_type_sk
    GROUP BY d.day_of_week, d.day_name, t.type_risk_level
""")

(df_daily_fraud_summary.write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("gold.agg_daily_fraud"))

print("gold.agg_daily_fraud refreshed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 6.2 ML feature store
# Built from the same clean set as the fact (`df_gold_clean`) so features and facts always describe the same transactions. Nulls get neutral defaults.

# CELL ********************

ml_feature_table = (
    df_gold_clean.select(
        "transaction_sk", "amount", "z_score", "behavioral_spike_ratio", "txns_last_24h",
        "balance_drain_ratio", "avg_last_10_txns", "is_first_action", "type_risk_level", "isFraud")
    .dropDuplicates(["transaction_sk"])
    .withColumn("is_high_risk_type", F.when(F.col("type_risk_level") == "High", 1).otherwise(0))
    .drop("type_risk_level")
    .fillna({"z_score": 0.0, "behavioral_spike_ratio": 1.0, "txns_last_24h": 0,
             "balance_drain_ratio": 0.0, "avg_last_10_txns": 0.0})
)

(ml_feature_table.write.format("delta")
    .mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("gold.fs_account_features"))

spark.sql("ALTER TABLE gold.fs_account_features SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
print("gold.fs_account_features created with Change Data Feed enabled.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Quality audit
# Hard gates (pipeline fails if any is violated):
# 1. **Row reconciliation:** `Silver = Fact (before dedup) + Quarantine + Math failures` for this run
# 2. **Amount reconciliation:** same identity on `SUM(amount)`
# 3. **Referential integrity:** no orphan `account_sk`, `txn_type_sk` or `step_sk` in the fact
# 4. **SCD2 health:** no account with more than one active version

# CELL ********************

def agg_stats(df):
    r = df.agg(F.count("*").alias("cnt"), F.coalesce(F.sum("amount"), F.lit(0.0)).alias("amt")).first()
    return r["cnt"], float(r["amt"])

fact_df = spark.table("gold.fact_transactions")

silver_cnt, silver_amt = agg_stats(df_silver)
fact_cnt,   fact_amt   = agg_stats(fact_df)
quar_cnt,   quar_amt   = agg_stats(spark.table("gold.quarantine_integrity_failures").filter(F.col("run_id") == RUN_ID))
math_cnt,   math_amt   = agg_stats(spark.table("gold.audit_math_failures").filter(F.col("run_id") == RUN_ID))

dups_removed = fact_before_cnt - fact_cnt   # only valid on a full refresh / first load of the fact

# Referential integrity: a NULL key never matches, so it is counted as an orphan too
orphan_accounts = fact_df.join(spark.table("gold.dim_account"),          "account_sk", "left_anti").count()
orphan_types    = fact_df.join(spark.table("gold.dim_transaction_type"), "txn_type_sk", "left_anti").count()
orphan_steps    = fact_df.join(spark.table("gold.dim_date"),             "step_sk",     "left_anti").count()

multi_active = (spark.table("gold.dim_account").filter("is_current = true")
                .groupBy("nameOrig_hashed").count().filter("count > 1").count())

row_gap = silver_cnt - (fact_before_cnt + quar_cnt + math_cnt)
amt_gap = silver_amt - (fact_before_amt + quar_amt + math_amt)

checks = {
    "Row reconciliation (Silver = Fact + Quarantine + Math)": row_gap == 0,
    "Amount reconciliation (tolerance $1.00)":                abs(amt_gap) < 1.0,
    "Referential integrity: account_sk":                      orphan_accounts == 0,
    "Referential integrity: txn_type_sk":                     orphan_types == 0,
    "Referential integrity: step_sk":                         orphan_steps == 0,
    "SCD2: one active version per account":                   multi_active == 0,
}

print("--- GOLD LAYER QUALITY REPORT ---")
print(f"Silver rows           : {silver_cnt:,}   (amount {silver_amt:,.2f})")
print(f"Fact rows             : {fact_cnt:,}   (amount {fact_amt:,.2f})")
print(f"Quarantined (integrity): {quar_cnt:,}   (amount {quar_amt:,.2f})")
print(f"Math failures         : {math_cnt:,}   (amount {math_amt:,.2f})")
print(f"Duplicates removed    : {dups_removed:,}")
print(f"Unexplained row gap   : {row_gap:,}   | amount gap: {amt_gap:,.2f}")
print()
for name, ok in checks.items():
    print(f"[{'PASS' if ok else 'FAIL'}] {name}")

if quar_cnt + math_cnt > 0:
    print("\nSample of rows excluded from the fact:")
    (spark.table("gold.quarantine_integrity_failures").filter(F.col("run_id") == RUN_ID)
        .select("transaction_sk", "amount", "step", "quarantine_reason").show(10, truncate=False))
    (spark.table("gold.audit_math_failures").filter(F.col("run_id") == RUN_ID)
        .select("transaction_sk", "amount", "step", "z_score", "math_failure_reason").show(10, truncate=False))

if not all(checks.values()):
    raise Exception("Gold audit FAILED. See the report above.")
print("\nSUCCESS: Gold layer audit passed.")

import json
from notebookutils import mssparkutils
result = {"status": "SUCCESS", "job_run_id": RUN_ID, "silver_rows": silver_cnt, "fact_rows": fact_cnt,
          "quarantined": quar_cnt, "math_failures": math_cnt}
print("Gold completed:", json.dumps(result))
mssparkutils.notebook.exit(json.dumps(result))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
