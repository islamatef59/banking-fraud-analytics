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

# #### **Silver 02: Data Integrity Audit**
# Runs notebook 01 in the same Spark session, then checks balance math per transaction, assigns a quality tier, profiles key columns, saves the tier summary, and publishes `v_audited_transactions` for the Gold notebook.

# CELL ********************

%run ./NB_SIL_01_Transformation_Security_and_Masking

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from datetime import datetime, timezone
from pyspark import StorageLevel
from pyspark.sql import functions as F

# ---------------- Config ----------------
INPUT_VIEW            = "v_security_cleaned"      # created by NB_SIL_01
OUTPUT_VIEW           = "v_audited_transactions"  # read by the Gold notebook
AUDIT_TABLE           = "silver.audit_integrity_summary"
PERSIST_AUDIT_SUMMARY = True                      # save the tier summary per run
PERFECT_TOLERANCE     = 0.01                      # gap below this = perfect ledger
ROUNDING_CEILING      = 1.00                      # gap below this = rounding noise
KEY_COLS              = ["transaction_sk", "nameOrig_hashed", "nameDest_hashed", "amount", "step"]

# Expected balance movement per transaction type (+1 = balance goes up by amount, -1 = goes down).
# A type that is missing from a map is NOT audited on that side (rule undefined), instead of being judged by the wrong formula.
# Confirm these against the profile printed below (type x quality_tier) before trusting them.
ORIGIN_SIGN = {"CASH_OUT": -1, "TRANSFER": -1, "PAYMENT": -1, "DEBIT": -1, "CASH_IN": +1}
DEST_SIGN   = {"CASH_OUT": +1, "TRANSFER": +1, "CASH_IN": -1}   # PAYMENT -> merchant (balances not tracked); DEBIT -> unverified

# run_id is resolved in NB_SIL_01 from the pipeline parameter (same session). Fallback only if this cell is run on its own.
AUDIT_RUN_ID = run_id if "run_id" in globals() else f"manual_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"
AUDITED_AT   = datetime.now(timezone.utc).replace(tzinfo=None)

# ---------------- 1. Load the cleaned Silver view ----------------
try:
    df_security = spark.table(INPUT_VIEW)
except Exception:
    raise RuntimeError(f"View '{INPUT_VIEW}' not found. Run NB_SIL_01 first (the %run cell above).")

# ---------------- 2. Balance gaps (type-aware) ----------------
# Expected: new balance = old balance + sign * amount, where the sign depends on the transaction type.
# The old rule (old - amount = new) was wrong for CASH_IN, so every CASH_IN landed in D_SYSTEM_ANOMALY.
def direction_expr(mapping):
    """+1 / -1 per transaction type; NULL for a type that is not in the mapping."""
    expr = None
    for txn_type, sign in mapping.items():
        cond = F.col("type") == txn_type
        expr = F.when(cond, F.lit(sign)) if expr is None else expr.when(cond, F.lit(sign))
    return expr

df_with_gaps = (df_security
    .withColumn("_origin_sign", direction_expr(ORIGIN_SIGN))
    .withColumn("_dest_sign",   direction_expr(DEST_SIGN))
    .withColumn("origin_gap", F.abs(F.col("oldBalanceOrg")  + F.col("_origin_sign") * F.col("amount") - F.col("newBalanceOrig")))
    .withColumn("dest_gap",   F.abs(F.col("oldBalanceDest") + F.col("_dest_sign")   * F.col("amount") - F.col("newBalanceDest")))   # NULL = destination not audited
    .withColumn("has_unmapped_type", F.col("type").isNotNull() & F.col("_origin_sign").isNull())
    .drop("_origin_sign", "_dest_sign")
)

# ---------------- 3. Quality tiers and flags ----------------
df_audited = (df_with_gaps
    .withColumn("quality_tier",
        F.when(F.col("origin_gap") < PERFECT_TOLERANCE, "A_PERFECT_LEDGER")
         .when(F.col("origin_gap") < ROUNDING_CEILING,  "B_ROUNDING_ERROR")
         .when(F.col("origin_gap") == F.col("amount"),  "C_GHOST_TRANSFER")   # balance did not move at all
         .otherwise("D_SYSTEM_ANOMALY"))                                      # note: NULL inputs also land here, see flag below
    .withColumn("has_missing_balance_input",                                  # lets you separate NULL-input rows from real anomalies
        F.col("amount").isNull() | F.col("oldBalanceOrg").isNull() | F.col("newBalanceOrig").isNull())
    .withColumn("is_untracked_destination",                                   # merchants never carry balances, so they are not "untracked"
        (F.col("oldBalanceDest") == 0) & (F.col("newBalanceDest") == 0)
        & ~F.coalesce(F.col("is_merchant_dest"), F.lit(False)))
    .withColumn("is_ledger_balanced",
        F.when((F.col("origin_gap") < PERFECT_TOLERANCE)
               & (F.col("dest_gap").isNull() | (F.col("dest_gap") < PERFECT_TOLERANCE)), True).otherwise(False))
    .withColumn("relative_origin_error",
        F.when(F.col("amount") != 0, F.round(F.col("origin_gap") / F.col("amount"), 4)).otherwise(F.lit(0.0)))
    # Single source of truth: same rule as NB_SIL_01, not a second copy of it
    .withColumn("risk_score", F.col("material_risk_level"))
)

# Several actions below read this data; keep it in memory instead of recomputing from Bronze each time
df_audited = df_audited.persist(StorageLevel.MEMORY_AND_DISK)

# ---------------- 4. Profile of key columns (one pass) ----------------
profile = df_audited.agg(
    F.count(F.lit(1)).alias("total_rows"),
    F.countDistinct("transaction_sk").alias("distinct_transaction_sk"),
    *[F.coalesce(F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)), F.lit(0)).alias(f"null_{c}") for c in KEY_COLS],
).first()

total_rows = profile["total_rows"]
print(f"Run {AUDIT_RUN_ID} | rows audited: {total_rows:,}")
print(f"Duplicate transaction_sk rows: {total_rows - profile['distinct_transaction_sk']:,}")
print("Null ratio per key column:")
for c in KEY_COLS:
    n = profile[f"null_{c}"]
    print(f"   {c:<18} {n:>12,}  ({(n / total_rows * 100) if total_rows else 0:.4f}%)")

# ---------------- 5. Audit summary by tier ----------------
audit_report = (df_audited.groupBy("quality_tier")
    .agg(F.count("*").alias("record_count"),
         F.avg("amount").alias("average_transfer_val"),
         F.max("origin_gap").alias("max_discrepancy"))
    .withColumn("pct_of_rows", F.round(F.col("record_count") * 100.0 / F.lit(max(total_rows, 1)), 2))
    .orderBy("quality_tier"))
audit_report.show(truncate=False)

n_missing = df_audited.filter(F.col("has_missing_balance_input")).count()
if n_missing:
    print(f"NOTE: {n_missing:,} rows have NULL amount/balances and are counted in D_SYSTEM_ANOMALY (has_missing_balance_input = true).")

print("Quality tier by transaction type (no type should be dominated by D_SYSTEM_ANOMALY):")
df_audited.groupBy("type").pivot("quality_tier").count().na.fill(0).orderBy("type").show(truncate=False)

n_unmapped = df_audited.filter(F.col("has_unmapped_type")).count()
if n_unmapped:
    print(f"WARNING: {n_unmapped:,} rows have a transaction type with no balance rule in ORIGIN_SIGN (has_unmapped_type = true).")

# ---------------- 6. Save the summary (safe to rerun: replaces only this run_id) ----------------
if PERSIST_AUDIT_SUMMARY:
    try:
        audit_out = (audit_report
            .withColumn("run_id", F.lit(AUDIT_RUN_ID))
            .withColumn("audited_at", F.lit(AUDITED_AT)))
        writer = audit_out.write.format("delta").mode("overwrite")
        if spark.catalog.tableExists(AUDIT_TABLE):
            writer = writer.option("replaceWhere", f"run_id = '{AUDIT_RUN_ID}'")
        writer.saveAsTable(AUDIT_TABLE)
        print(f"Audit summary saved to {AUDIT_TABLE} (run_id={AUDIT_RUN_ID}).")
    except Exception as e:
        print(f"WARNING: could not save audit summary: {str(e).splitlines()[0][:150]}")

# ---------------- 7. Publish for the Gold stage ----------------
df_audited.createOrReplaceTempView(OUTPUT_VIEW)
print("--- Data Integrity and Audit applied ---")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
