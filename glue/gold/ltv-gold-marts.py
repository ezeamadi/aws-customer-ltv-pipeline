"""
Build the reporting marts with month-aligned window replace and reconciliation checks:
sales_daily, restaurant_performance_monthly (incl. revenue per active day),
loyalty_comparison_monthly (members vs non-members, individuals only).
Reads:  ltv_silver.order_lines, ltv_silver.orders, ltv_gold.customer_profile_snapshot
Writes: ltv_gold.sales_daily, ltv_gold.restaurant_performance_monthly, ltv_gold.loyalty_comparison_monthly
"""

import sys
from datetime import date, timedelta
from pyspark.sql import functions as F, Window
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME", "RUN_DATE", "LOOKBACK_DAYS"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

RUN_DATE = date.fromisoformat(args["RUN_DATE"])
LOOKBACK_DAYS = int(args["LOOKBACK_DAYS"])

def month_start(d): return d.replace(day=1)
def next_month(d): return (month_start(d) + timedelta(days=32)).replace(day=1)

WINDOW_START = month_start(RUN_DATE - timedelta(days=LOOKBACK_DAYS))  
WINDOW_END = next_month(RUN_DATE)                                      # exclusive
RUN_MONTH = month_start(RUN_DATE)
RUN_MONTH_COMPLETE = (RUN_DATE + timedelta(days=1)).day == 1           # is RUN_DATE a month end?
print(f"[PARAMS] run_date={RUN_DATE} lookback_days={LOOKBACK_DAYS} "
      f"window=[{WINDOW_START}, {WINDOW_END}) run_month_complete={RUN_MONTH_COMPLETE}")

LINES = f"{lc.CATALOG}.ltv_silver.order_lines"
ORDERS = f"{lc.CATALOG}.ltv_silver.orders"
SNAPSHOT = f"{lc.CATALOG}.ltv_gold.customer_profile_snapshot"
SALES = f"{lc.CATALOG}.ltv_gold.sales_daily"
REST = f"{lc.CATALOG}.ltv_gold.restaurant_performance_monthly"
LOYALTY = f"{lc.CATALOG}.ltv_gold.loyalty_comparison_monthly"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SALES} (
  business_date DATE, restaurant_id STRING, category STRING, category_group STRING,
  order_hour_local INT, revenue DECIMAL(14,2), unit_count INT, line_count INT,
  identified_revenue DECIMAL(14,2), anonymous_revenue DECIMAL(14,2), built_at TIMESTAMP)
USING iceberg PARTITIONED BY (months(business_date))
LOCATION 's3://ltv-gold-dea/sales_daily' TBLPROPERTIES ('format-version'='2')""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {REST} (
  month DATE, restaurant_id STRING, revenue DECIMAL(14,2), order_count INT,
  aov DECIMAL(12,2), active_days INT, orders_per_day DECIMAL(10,2),
  revenue_per_active_day DECIMAL(12,2), revenue_rank INT, revenue_per_day_rank INT,
  is_partial_month BOOLEAN, built_at TIMESTAMP)
USING iceberg PARTITIONED BY (month)
LOCATION 's3://ltv-gold-dea/restaurant_performance_monthly' TBLPROPERTIES ('format-version'='2')""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {LOYALTY} (
  snapshot_month DATE, member_group STRING, customers INT,
  avg_spend DECIMAL(12,2), avg_orders DECIMAL(10,2), repeat_rate DECIMAL(6,4),
  avg_total_spent DECIMAL(12,2), avg_predicted_clv_12m DECIMAL(12,2),
  loyalty_order_aov DECIMAL(12,2), non_loyalty_order_aov DECIMAL(12,2),
  is_partial_month BOOLEAN, built_at TIMESTAMP)
USING iceberg PARTITIONED BY (snapshot_month)
LOCATION 's3://ltv-gold-dea/loyalty_comparison_monthly' TBLPROPERTIES ('format-version'='2')""")

lines = spark.table(LINES).filter(~F.coalesce(F.col("is_deleted"), F.lit(False)))
orders = spark.table(ORDERS)
DATA_START_MONTH = month_start(orders.agg(F.min("business_date")).first()[0])

date_in_window = (F.col("business_date") >= F.lit(WINDOW_START)) & (F.col("business_date") < F.lit(WINDOW_END))
def month_in_window(c):
    return (F.col(c) >= F.lit(WINDOW_START)) & (F.col(c) < F.lit(WINDOW_END))
def partial_flag(c):                                          
    return ((F.col(c) == F.lit(DATA_START_MONTH)) |
            ((F.col(c) == F.lit(RUN_MONTH)) & F.lit(not RUN_MONTH_COMPLETE)))

def check(name, a, b):
    print(f"[{name}] {a} vs {b} -> {'OK' if a == b else 'MISMATCH'}")
    if a != b:
        raise ValueError(f"{name} reconciliation failed: {a} != {b}")

orders_window_revenue = orders.filter(date_in_window).agg(F.sum("order_revenue")).first()[0]
orders_total_revenue = orders.agg(F.sum("order_revenue")).first()[0]

# ======================= sales_daily =======================
def build_sales():
    anon = F.col("is_anonymous")
    out = (lines.filter(date_in_window)
           .groupBy("business_date", "restaurant_id", "category", "category_group", "order_hour_local")
           .agg(F.sum("line_revenue").cast("decimal(14,2)").alias("revenue"),
                F.sum("item_quantity").cast("int").alias("unit_count"),
                F.count("*").cast("int").alias("line_count"),
                F.sum(F.when(~anon, F.col("line_revenue")).otherwise(F.lit(0))).cast("decimal(14,2)")
                 .alias("identified_revenue"),
                F.sum(F.when(anon, F.col("line_revenue")).otherwise(F.lit(0))).cast("decimal(14,2)")
                 .alias("anonymous_revenue"))
           .withColumn("order_hour_local", F.col("order_hour_local").cast("int"))
           .withColumn("built_at", F.current_timestamp()))
    out.writeTo(SALES).overwrite(date_in_window)

    t = spark.table(SALES)
    keys = ["business_date", "restaurant_id", "category", "category_group", "order_hour_local"]
    rows = t.count()
    if rows != t.select(*keys).distinct().count():
        raise ValueError("sales_daily grain broken")
    w = t.filter(date_in_window).agg(F.sum("revenue"), F.sum("identified_revenue"),
                                     F.sum("anonymous_revenue")).first()
    check("SALES_WINDOW_vs_ORDERS", w[0], orders_window_revenue)
    check("SALES_SPLIT", w[1] + w[2], w[0])
    check("SALES_TOTAL_vs_ORDERS", t.agg(F.sum("revenue")).first()[0], orders_total_revenue)
    print(f"[SALES] rows={rows}")
    return {"read": lines.count(), "written": rows, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], RUN_DATE, "sales_daily", build_sales)

# ======================= restaurant_performance_monthly =======================
def build_restaurants():
    m = (orders.filter(date_in_window)
         .withColumn("month", F.trunc("business_date", "month"))
         .groupBy("month", "restaurant_id")
         .agg(F.sum("order_revenue").alias("revenue"), F.count("*").alias("order_count"),
              F.countDistinct("business_date").alias("active_days")))
    by_month = Window.partitionBy("month")
    out = (m.withColumn("aov", F.col("revenue") / F.col("order_count"))
            .withColumn("orders_per_day", F.col("order_count") / F.col("active_days"))
            .withColumn("revenue_per_active_day", F.col("revenue") / F.col("active_days"))   # Idea 3
            .withColumn("revenue_rank", F.rank().over(by_month.orderBy(F.desc("revenue"))))
            .withColumn("revenue_per_day_rank",
                        F.rank().over(by_month.orderBy(F.desc("revenue_per_active_day"))))
            .withColumn("is_partial_month", partial_flag("month"))
            .select("month", "restaurant_id", F.col("revenue").cast("decimal(14,2)"),
                    F.col("order_count").cast("int"), F.col("aov").cast("decimal(12,2)"),
                    F.col("active_days").cast("int"), F.col("orders_per_day").cast("decimal(10,2)"),
                    F.col("revenue_per_active_day").cast("decimal(12,2)"),
                    F.col("revenue_rank").cast("int"), F.col("revenue_per_day_rank").cast("int"),
                    "is_partial_month", F.current_timestamp().alias("built_at")))
    out.writeTo(REST).overwrite(month_in_window("month"))

    t = spark.table(REST)
    rows = t.count()
    if rows != t.select("month", "restaurant_id").distinct().count():
        raise ValueError("restaurant_performance_monthly grain broken")
    check("REST_WINDOW_vs_ORDERS",
          t.filter(month_in_window("month")).agg(F.sum("revenue")).first()[0], orders_window_revenue)
    latest_full = t.filter(~F.col("is_partial_month")).agg(F.max("month")).first()[0]
    print(f"[RESTAURANT] rows={rows} latest_full_month={latest_full} (ranked by revenue per active day)")
    (t.filter(F.col("month") == F.lit(latest_full))
      .select("restaurant_id", "revenue", "active_days", "revenue_per_active_day",
              "revenue_rank", "revenue_per_day_rank")
      .orderBy("revenue_per_day_rank").show(30, truncate=False))
    return {"read": orders.count(), "written": rows, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], RUN_DATE, "restaurant_performance_monthly", build_restaurants)

# ======================= loyalty_comparison_monthly =======================
def build_loyalty():
    snap = spark.table(SNAPSHOT).filter(month_in_window("snapshot_month") &
                                        (F.col("orders_last_12m") > 0) &
                                        ~F.col("is_suspected_business"))
                                        
    groups = (snap.withColumn("member_group",
                              F.when(F.col("is_loyalty_member"), "Member").otherwise("Non-member"))
              .groupBy("snapshot_month", "member_group")
              .agg(F.count("*").alias("customers"),
                   F.avg("spend_last_12m").alias("avg_spend"),
                   F.avg("orders_last_12m").alias("avg_orders"),
                   F.avg((F.col("orders_last_12m") >= 2).cast("double")).alias("repeat_rate"),
                   F.avg("total_spent").alias("avg_total_spent"),
                   F.avg("predicted_clv_12m").alias("avg_predicted_clv_12m")))

    loyal = F.col("is_loyalty")
    aov = (orders.filter(date_in_window)                                     
           .withColumn("snapshot_month", F.trunc("business_date", "month"))
           .groupBy("snapshot_month")
           .agg((F.sum(F.when(loyal, F.col("order_revenue"))) /
                 F.count(F.when(loyal, True))).alias("loyalty_order_aov"),
                (F.sum(F.when(~loyal, F.col("order_revenue"))) /
                 F.count(F.when(~loyal, True))).alias("non_loyalty_order_aov")))

    out = (groups.join(aov, "snapshot_month", "left")
           .withColumn("is_partial_month", partial_flag("snapshot_month"))
           .select("snapshot_month", "member_group", F.col("customers").cast("int"),
                   F.col("avg_spend").cast("decimal(12,2)"), F.col("avg_orders").cast("decimal(10,2)"),
                   F.col("repeat_rate").cast("decimal(6,4)"),
                   F.col("avg_total_spent").cast("decimal(12,2)"),
                   F.col("avg_predicted_clv_12m").cast("decimal(12,2)"),
                   F.col("loyalty_order_aov").cast("decimal(12,2)"),
                   F.col("non_loyalty_order_aov").cast("decimal(12,2)"),
                   "is_partial_month", F.current_timestamp().alias("built_at")))
    out.writeTo(LOYALTY).overwrite(month_in_window("snapshot_month"))

    t = spark.table(LOYALTY)
    rows = t.count()
    if rows != t.select("snapshot_month", "member_group").distinct().count():
        raise ValueError("loyalty_comparison_monthly grain broken")
    cur_customers = t.filter(F.col("snapshot_month") == F.lit(RUN_MONTH)).agg(F.sum("customers")).first()[0]
    snap_recent = (spark.table(SNAPSHOT).filter((F.col("snapshot_month") == F.lit(RUN_MONTH)) &
                                                (F.col("orders_last_12m") > 0) &
                                                ~F.col("is_suspected_business")).count())
                                                
    check("LOYALTY_CUSTOMERS_vs_SNAPSHOT", cur_customers, snap_recent)
    print(f"[LOYALTY] rows={rows} — last 13 months:")
    (t.filter(F.col("snapshot_month") >= F.add_months(F.lit(RUN_MONTH), -12))
      .select("snapshot_month", "member_group", "customers", "avg_spend", "avg_orders",
              "repeat_rate", "avg_predicted_clv_12m", "loyalty_order_aov", "non_loyalty_order_aov")
      .orderBy("snapshot_month", "member_group").show(30, truncate=False))
    return {"read": snap.count(), "written": rows, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], RUN_DATE, "loyalty_comparison_monthly", build_loyalty)
job.commit()