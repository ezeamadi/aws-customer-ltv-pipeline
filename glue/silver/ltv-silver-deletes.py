"""
Soft-delete detection without CDC: compare Silver lines with the day's source key snapshot.
Guards: only lines created before the snapshot are judged; a circuit breaker refuses to delete
more than MAX_DELETE_PCT of active lines. Restores keys that reappear; cascades to options.
Reads:  Bronze order_items_keys (one load_date), ltv_silver.order_lines
Writes: is_deleted / deleted_at in ltv_silver.order_lines and ltv_silver.order_line_options
"""

import sys
from pyspark.sql import functions as F
from datetime import date
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME", "LOAD_DATE", "BRONZE_BUCKET", "MAX_DELETE_PCT", "TEST_DROP_KEYS"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

LINES = f"{lc.CATALOG}.ltv_silver.order_lines"
OPTIONS = f"{lc.CATALOG}.ltv_silver.order_line_options"
RUN_DATE_STR = args["LOAD_DATE"]                  # text: for S3 paths
RUN_DATE = date.fromisoformat(RUN_DATE_STR)       # real date: for the audit table
print(f"[PARAMS] load_date={RUN_DATE_STR} max_delete_pct={args['MAX_DELETE_PCT']} "
      f"test_drop_keys={args['TEST_DROP_KEYS']}") # Test hook used to simulate source deletes
KEYS_PATH = f"s3://{args['BRONZE_BUCKET']}/order_items_keys/load_date={RUN_DATE_STR}/"
not_deleted = ~F.coalesce(F.col("is_deleted"), F.lit(False))   # NULL-safe

def detect():
    keys_raw = spark.read.parquet(KEYS_PATH)
    snapshot_ts = keys_raw.agg(F.max("_extracted_at")).first()[0]
    keys = (keys_raw.filter(F.col("LINEITEM_ID").isNotNull())
            .select(F.col("LINEITEM_ID").cast("string").alias("lineitem_id")).distinct())

    # TEST ONLY: pretend N lines were deleted in the source (always 0 in production)
    n_test = int(args["TEST_DROP_KEYS"])
    if n_test > 0:
        victims = (spark.table(LINES).filter(not_deleted)
                   .orderBy("lineitem_id").limit(n_test).select("lineitem_id"))
        keys = keys.join(victims, "lineitem_id", "left_anti")
        if n_test <= 10:
            print(f"[TEST] dropped keys: {[r[0] for r in victims.collect()]}")

    key_count = keys.count()
    if key_count == 0:                                            
        raise ValueError(f"Keys snapshot empty at {KEYS_PATH}; refusing to delete everything")

    silver = spark.table(LINES).select(
        F.col("lineitem_id").cast("string").alias("lineitem_id"), "business_date",
        "order_ts_utc", F.coalesce("is_deleted", F.lit(False)).alias("is_deleted"))
    judged = silver.filter(F.col("order_ts_utc") <= F.lit(snapshot_ts))  

    flagged = (judged.join(keys.withColumn("in_source", F.lit(True)), "lineitem_id", "left")
               .withColumn("should_be_deleted", F.col("in_source").isNull()))
    to_delete = flagged.filter("should_be_deleted AND NOT is_deleted")   
    to_restore = flagged.filter("NOT should_be_deleted AND is_deleted")  

    active = silver.filter("NOT is_deleted").count()
    n_del, n_res = to_delete.count(), to_restore.count()
    print(f"[KEYS] snapshot_at={snapshot_ts} keys={key_count} judged={judged.count()} "
          f"active={active} to_delete={n_del} to_restore={n_res}")

    max_pct = float(args["MAX_DELETE_PCT"])
    if n_del > active * max_pct / 100:                            
        raise ValueError(f"Circuit breaker: {n_del} deletes > {max_pct}% of {active} active lines. "
                         "Nothing changed. Investigate the keys extract before rerunning.")

    if n_del + n_res == 0:
        print("[MERGE] skipped: nothing changed")
    else:
        changes = (to_delete.select("lineitem_id", "business_date").withColumn("new_deleted", F.lit(True))
                   .unionByName(to_restore.select("lineitem_id", "business_date")
                                .withColumn("new_deleted", F.lit(False)))
                   .withColumn("changed_at", F.current_timestamp())
                   .localCheckpoint())
        changes.createOrReplaceTempView("changes")
        for table in (LINES, OPTIONS):                           
            spark.sql(f"""
                MERGE INTO {table} t
                USING changes c
                ON t.lineitem_id = c.lineitem_id AND t.business_date = c.business_date
                WHEN MATCHED THEN UPDATE SET
                  t.is_deleted = c.new_deleted,
                  t.deleted_at = CASE WHEN c.new_deleted THEN c.changed_at ELSE NULL END""")

    lines_deleted = spark.table(LINES).filter("is_deleted").count()
    options_deleted = spark.table(OPTIONS).filter("is_deleted").count()
    print(f"[RESULT] lines_deleted_total={lines_deleted} options_deleted_total={options_deleted}")
    return {"read": key_count, "written": n_del + n_res, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], RUN_DATE, "order_lines_deletes", detect)
job.commit()