"""
Smoke test for the shared library: wraps a dummy step with the audit helper and prints
the resulting audit rows and Iceberg snapshots.
Writes: ltv_ops.pipeline_audit
"""

import sys
from datetime import date
from awsglue.utils import getResolvedOptions
import ltv_common as lc

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()

lc.ensure_audit_table(spark)

def pretend_work():
    df = spark.range(1000)          # a tiny made-up table: numbers 0..999
    n = df.count()
    return {"read": n, "written": n, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], date(2024, 2, 19), "smoke_test", pretend_work)

print("---- diary ----")
spark.sql(f"SELECT status, rows_read, event_ts FROM {lc.AUDIT_TABLE} ORDER BY event_ts").show(truncate=False)
print("---- Iceberg snapshots (one per write) ----")
spark.sql(f"SELECT snapshot_id, committed_at, operation FROM {lc.AUDIT_TABLE}.snapshots").show(truncate=False)

job.commit()