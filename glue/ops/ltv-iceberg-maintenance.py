"""
Weekly Iceberg maintenance for every Silver, Gold and ops table: compaction, manifest rewrite,
snapshot expiry (RETAIN_DAYS, keep RETAIN_LAST), orphan-file removal (dry-run option, >= 3 days old).
Prints before/after stats; continues past a failing table and fails at the end.
Reads/writes: all lakehouse Iceberg tables and their metadata
"""

import sys
from datetime import datetime, timedelta, timezone
from pyspark.sql import functions as F
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME", "RETAIN_DAYS", "RETAIN_LAST", "ORPHAN_DAYS", "ORPHAN_DRY_RUN"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

RETAIN_DAYS = int(args["RETAIN_DAYS"])
RETAIN_LAST = int(args["RETAIN_LAST"])
ORPHAN_DAYS = int(args["ORPHAN_DAYS"])
ORPHAN_DRY_RUN = args["ORPHAN_DRY_RUN"].strip().lower() == "true"
if ORPHAN_DAYS < 3:
    raise ValueError("ORPHAN_DAYS must be >= 3: younger files may belong to a write that is still running")

now = datetime.now(timezone.utc).replace(tzinfo=None)
EXPIRE_BEFORE = (now - timedelta(days=RETAIN_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
ORPHAN_BEFORE = (now - timedelta(days=ORPHAN_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
print(f"[PARAMS] expire snapshots before {EXPIRE_BEFORE} UTC (keep last {RETAIN_LAST}); "
      f"orphans older than {ORPHAN_BEFORE} UTC; orphan_dry_run={ORPHAN_DRY_RUN}")

C = lc.CATALOG
TABLES = [
    "ltv_silver.order_lines", "ltv_silver.order_line_options", "ltv_silver.orders",
    "ltv_silver.dim_customer", "ltv_silver.dim_restaurant", "ltv_silver.dim_date",
    "ltv_silver.ref_category_map", "ltv_silver.quarantine",
    "ltv_gold.fact_customer_daily_activity", "ltv_gold.customer_profile_snapshot",
    "ltv_gold.sales_daily", "ltv_gold.restaurant_performance_monthly",
    "ltv_gold.loyalty_comparison_monthly", "ltv_gold.clv_backtest", "ltv_gold.clv_model_params",
    "ltv_ops.pipeline_audit",                      # last: this job writes to it while running
]

def stats(t):
    """Snapshots; files in the current version; distinct files kept alive by ANY snapshot."""
    snaps = spark.table(f"{C}.{t}.snapshots").count()
    cur = spark.table(f"{C}.{t}.files").agg(F.count("*"), F.coalesce(F.sum("file_size_in_bytes"), F.lit(0))).first()
    alld = (spark.table(f"{C}.{t}.all_data_files").select("file_path", "file_size_in_bytes")
            .dropDuplicates(["file_path"])
            .agg(F.count("*"), F.coalesce(F.sum("file_size_in_bytes"), F.lit(0))).first())
    return {"snapshots": snaps, "current_files": cur[0], "all_files": alld[0],
            "all_mb": round(alld[1] / 1024 / 1024, 2)}


# Small-file tables compact in small groups with partial commits (see pipeline_audit: 248 files, ~3.5 KB each)
COMPACT_OPTIONS = {
    "ltv_ops.pipeline_audit": "'max-file-group-size-bytes', '131072', "
                              "'partial-progress.enabled', 'true', 'partial-progress.max-commits', '10'",
}

results = []

def maintain(t):
    before = stats(t)
    
    print(f"[STEP] {t}: compact")
    extra = COMPACT_OPTIONS.get(t, "")
    rw = spark.sql(f"CALL {C}.system.rewrite_data_files(table => '{t}', "
                   f"options => map('min-input-files', '2'{', ' + extra if extra else ''}))").first().asDict()
    
    print(f"[STEP] {t}: rewrite manifests")
    spark.sql(f"CALL {C}.system.rewrite_manifests(table => '{t}')").collect()
    
    print(f"[STEP] {t}: expire")
    ex = spark.sql(f"CALL {C}.system.expire_snapshots(table => '{t}', "
                   f"older_than => TIMESTAMP '{EXPIRE_BEFORE}', retain_last => {RETAIN_LAST})").first().asDict()
    
    print(f"[STEP] {t}: orphans")
    orphans = [r[0] for r in spark.sql(
        f"CALL {C}.system.remove_orphan_files(table => '{t}', "
        f"older_than => TIMESTAMP '{ORPHAN_BEFORE}', dry_run => {str(ORPHAN_DRY_RUN).lower()})").collect()]
    after = stats(t)
    results.append((t, before["snapshots"], after["snapshots"], before["current_files"], after["current_files"],
                    before["all_files"], after["all_files"], before["all_mb"], after["all_mb"],
                    int(rw.get("rewritten_data_files_count", 0)), int(ex.get("deleted_data_files_count", 0)),
                    len(orphans)))
    for path in orphans[:5]:
        print(f"[ORPHAN{' (dry run)' if ORPHAN_DRY_RUN else ''}] {t}: {path}")
    if len(orphans) > 5:
        print(f"[ORPHAN] {t}: … and {len(orphans) - 5} more")
    return {"read": before["all_files"], "written": after["all_files"], "rejected": 0}

failures = []
for t in TABLES:
    try:
        lc.audited(spark, run_id, args["JOB_NAME"], None, f"maintenance.{t}", lambda t=t: maintain(t))
    except Exception as e:     # keep going; fail at the end
        failures.append(t)
        print(f"[FAILED] {t}: {str(e)[:400]}")

print("[MAINTENANCE] before → after (all_files / all_mb = everything kept alive by any snapshot)")
spark.createDataFrame(results, "table STRING, snaps_before INT, snaps_after INT, files_before INT, "
                      "files_after INT, all_files_before INT, all_files_after INT, all_mb_before DOUBLE, "
                      "all_mb_after DOUBLE, compacted INT, expired_files_deleted INT, orphans INT"
                      ).show(30, truncate=False)

if failures:
    raise RuntimeError(f"Maintenance failed for {len(failures)} table(s): {failures}")
job.commit()