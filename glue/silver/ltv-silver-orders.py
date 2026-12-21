"""
Build one row per order from non-deleted lines. Fails if order-level attributes conflict
across lines; reconciles order and revenue totals with the lines.
Reads:  ltv_silver.order_lines
Writes: ltv_silver.orders (replaced, partitioned by month)
"""

import sys
from pyspark.sql import functions as F
from pyspark.sql.functions import partitioning  
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

LINES = f"{lc.CATALOG}.ltv_silver.order_lines"
TABLE = f"{lc.CATALOG}.ltv_silver.orders"
ORDER_ATTRS = ["user_id", "is_anonymous", "restaurant_id", "app_name", "order_ts_utc",
               "business_date", "order_hour_local", "is_loyalty", "card_number_hash"]

def build():
    lines = spark.table(LINES).filter(~F.col("is_deleted")).cache()
    lines_read = lines.count()

    # ---------- Enforce the profiling assumption ----------
    conflicts = (lines.groupBy("order_id")
                 .agg(*[F.countDistinct(F.coalesce(F.col(c).cast("string"), F.lit("<null>"))).alias(c)
                        for c in ORDER_ATTRS])
                 .filter(" OR ".join(f"`{c}` > 1" for c in ORDER_ATTRS)))
    n_conflicts = conflicts.count()
    if n_conflicts:
        conflicts.show(20, truncate=False)
        raise ValueError(f"{n_conflicts} orders have conflicting order-level values; see above")

    # ---------- One row per order ----------
    orders = (lines.groupBy("order_id")
        .agg(*[F.max(c).alias(c) for c in ORDER_ATTRS],
             F.count("*").alias("line_count"),
             F.sum("item_quantity").alias("unit_count"),
             F.sum("deposit_amount").cast("decimal(12,2)").alias("deposit_total"),
             F.sum("line_revenue").cast("decimal(12,2)").alias("order_revenue"))
        .withColumn("is_bulk_order", F.col("unit_count") >= 50))

    # ---------- Rebuild (derived data -> replace), partitioned by month ----------
    (orders.writeTo(TABLE).using("iceberg")
            .partitionedBy(partitioning.months("business_date"))
            .tableProperty("format-version", "2")
            .createOrReplace())

    # ---------- Reconcile: revenue and order counts must match the lines ----------
    written = spark.table(TABLE)
    order_count = written.count()
    distinct_orders = lines.select("order_id").distinct().count()
    lines_revenue = lines.agg(F.sum("line_revenue")).collect()[0][0]
    orders_revenue = written.agg(F.sum("order_revenue")).collect()[0][0]
    print(f"[ORDERS] lines={lines_read} orders={order_count} distinct_order_ids={distinct_orders} "
          f"revenue_lines={lines_revenue} revenue_orders={orders_revenue} "
          f"bulk_orders={written.filter('is_bulk_order').count()}")
    if order_count != distinct_orders or lines_revenue != orders_revenue:
        raise ValueError("orders does not reconcile with order_lines")
    return {"read": lines_read, "written": order_count, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], None, "orders", build)
job.commit()