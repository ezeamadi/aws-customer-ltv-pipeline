"""
Customer x purchase-day fact: orders, revenue, gaps between purchases and cumulative value,
computed over full history and written for a month-aligned lookback window (atomic replace).
Reads:  ltv_silver.orders, ltv_silver.dim_customer
Writes: ltv_gold.fact_customer_daily_activity; reconciles to Silver to the cent
"""

import sys
from datetime import date, timedelta
from pyspark.sql import functions as F, Window
import ltv_common as lc 

args = lc.resolve_args(sys.argv, ["JOB_NAME", "RUN_DATE", "LOOKBACK_DAYS"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

# Cast parameters right away (our rule)
RUN_DATE = date.fromisoformat(args["RUN_DATE"])
LOOKBACK_DAYS = int(args["LOOKBACK_DAYS"])
raw_start = RUN_DATE - timedelta(days=LOOKBACK_DAYS)
WINDOW_START = raw_start.replace(day=1)     
WINDOW_END = (RUN_DATE.replace(day=1) + timedelta(days=32)).replace(day=1)  # 1st of next month (exclusive)
print(f"[PARAMS] run_date={RUN_DATE} lookback_days={LOOKBACK_DAYS} "
      f"window=[{WINDOW_START}, {WINDOW_END})")

ORDERS = f"{lc.CATALOG}.ltv_silver.orders"
DIM_CUSTOMER = f"{lc.CATALOG}.ltv_silver.dim_customer"
FACT = f"{lc.CATALOG}.ltv_gold.fact_customer_daily_activity"

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {lc.CATALOG}.ltv_gold")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FACT} (
  user_id STRING, business_date DATE,
  orders INT, line_count INT, unit_count INT,
  revenue DECIMAL(12,2), deposit_total DECIMAL(12,2), avg_order_value DECIMAL(12,2),
  loyalty_orders INT, bulk_orders INT, restaurants_visited INT,
  purchase_day_number INT, is_first_purchase_day BOOLEAN, days_since_prev_purchase INT,
  built_at TIMESTAMP)
USING iceberg
PARTITIONED BY (months(business_date))
LOCATION 's3://ltv-gold-dea/fact_customer_daily_activity'
TBLPROPERTIES ('format-version'='2')""")

# Schema evolution: add columns only if they're missing (safe to rerun)
if "cumulative_revenue" not in spark.table(FACT).columns:
    spark.sql(f"ALTER TABLE {FACT} ADD COLUMNS (cumulative_orders INT, cumulative_revenue DECIMAL(14,2))")

in_window = (F.col("business_date") >= F.lit(WINDOW_START)) & (F.col("business_date") < F.lit(WINDOW_END))

def build():
    orders = spark.table(ORDERS)
    known = orders.filter(~F.col("is_anonymous"))

    # one row per customer per purchase day
    daily = known.groupBy("user_id", "business_date").agg(
        F.count("*").alias("orders"),
        F.sum("line_count").alias("line_count"),
        F.sum("unit_count").alias("unit_count"),
        F.sum("order_revenue").alias("revenue"),
        F.sum("deposit_total").alias("deposit_total"),
        F.sum(F.col("is_loyalty").cast("int")).alias("loyalty_orders"),
        F.sum(F.col("is_bulk_order").cast("int")).alias("bulk_orders"),
        F.countDistinct("restaurant_id").alias("restaurants_visited"))

    # window functions over FULL history, filter afterwards
    by_user = Window.partitionBy("user_id").orderBy("business_date")
    daily = (daily
             .withColumn("purchase_day_number", F.row_number().over(by_user))
             .withColumn("is_first_purchase_day", F.col("purchase_day_number") == 1)
             .withColumn("days_since_prev_purchase", F.datediff("business_date", F.lag("business_date").over(by_user)))
             .withColumn("cumulative_orders", F.sum("orders").over(by_user.rowsBetween(Window.unboundedPreceding, Window.currentRow)))
             .withColumn("cumulative_revenue", F.sum("revenue").over(by_user.rowsBetween(Window.unboundedPreceding, Window.currentRow))))

    final = (daily.filter(in_window).select(
        "user_id", "business_date",
        F.col("orders").cast("int"), F.col("line_count").cast("int"), F.col("unit_count").cast("int"),
        F.col("revenue").cast("decimal(12,2)"), F.col("deposit_total").cast("decimal(12,2)"),
        (F.col("revenue") / F.col("orders")).cast("decimal(12,2)").alias("avg_order_value"),
        F.col("loyalty_orders").cast("int"), F.col("bulk_orders").cast("int"),
        F.col("restaurants_visited").cast("int"),
        F.col("purchase_day_number").cast("int"), "is_first_purchase_day",
        F.col("days_since_prev_purchase").cast("int"),
        F.col("cumulative_orders").cast("int"), F.col("cumulative_revenue").cast("decimal(14,2)"),
        F.current_timestamp().alias("built_at")))

    # atomically replace exactly the window's months
    final.writeTo(FACT).overwrite(in_window)

    # ---------------- checks ----------------
    fact = spark.table(FACT)
    rows = fact.count()
    keys = fact.select("user_id", "business_date").distinct().count()
    if rows != keys:
        raise ValueError(f"Grain broken: {rows} rows but {keys} distinct (user_id, business_date)")

    w_fact = fact.filter(in_window).agg(F.sum("revenue"), F.sum("orders")).first()
    w_silver = known.filter(in_window).agg(F.sum("order_revenue"), F.count("*")).first()
    print(f"[WINDOW] fact_revenue={w_fact[0]} silver_revenue={w_silver[0]} "
          f"fact_orders={w_fact[1]} silver_orders={w_silver[1]}")
    if w_fact[0] != w_silver[0] or w_fact[1] != w_silver[1]:
        raise ValueError("Window reconciliation failed")

    total_silver = orders.agg(F.sum("order_revenue")).first()[0]
    anon = orders.filter("is_anonymous").agg(F.sum("order_revenue")).first()[0]
    total_fact = fact.agg(F.sum("revenue")).first()[0]
    first_days = fact.filter("is_first_purchase_day").count()
    customers = spark.table(DIM_CUSTOMER).count()
    print(f"[TOTAL] fact_rows={rows} known_revenue={total_fact} anonymous_revenue={anon} "
          f"sum={total_fact + anon} silver_total={total_silver} "
          f"anonymous_share={anon / total_silver * 100:.2f}%")
    print(f"[FIRST] first_purchase_days={first_days} dim_customer={customers}")
    last_cum = fact.groupBy("user_id").agg(F.max("cumulative_revenue").alias("c")).agg(F.sum("c")).first()[0]
    nulls = fact.filter(F.col("cumulative_revenue").isNull()).count()
    print(f"[CUMULATIVE] sum_of_final_cumulative={last_cum} known_revenue={total_fact} null_rows={nulls}")
    return {"read": known.count(), "written": final.count(), "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], RUN_DATE, "fact_customer_daily_activity", build)
job.commit()