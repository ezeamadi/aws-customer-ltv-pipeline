"""
Point-in-time monthly customer profile: lifetime value, RFM, churn status, CLV tier, as-of loyalty
and business flags, and predicted 12-month CLV from the model in clv_model_params (with lineage).
MODE=daily rewrites the current month; MODE=backfill rebuilds every month.
Reads:  ltv_gold.fact_customer_daily_activity, ltv_silver.orders, ltv_silver.dim_customer, ltv_gold.clv_model_params
Writes: ltv_gold.customer_profile_snapshot; checks no row uses data after its as_of_date
"""

import sys
from datetime import date, timedelta
from pyspark.sql import functions as F, Window
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME", "RUN_DATE", "MODE", "MODEL_VERSION", "PARAM_CALIBRATION_MONTH", 
                                    "BIZ_ORDERS_PER_DAY", "BIZ_STORES_PER_DAY"])

BIZ_OPD = float(args["BIZ_ORDERS_PER_DAY"])
BIZ_STORES = int(args["BIZ_STORES_PER_DAY"])

MODEL_VERSION = args["MODEL_VERSION"]
PARAM_CALIB = date.fromisoformat(args["PARAM_CALIBRATION_MONTH"])
PARAMS = f"{lc.CATALOG}.ltv_gold.clv_model_params"

sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

RUN_DATE = date.fromisoformat(args["RUN_DATE"])
MODE = args["MODE"]
if MODE not in ("daily", "backfill"):
    raise ValueError(f"MODE must be 'daily' or 'backfill', got '{MODE}'")

FACT = f"{lc.CATALOG}.ltv_gold.fact_customer_daily_activity"
ORDERS = f"{lc.CATALOG}.ltv_silver.orders"
DIM_CUSTOMER = f"{lc.CATALOG}.ltv_silver.dim_customer"
SNAPSHOT = f"{lc.CATALOG}.ltv_gold.customer_profile_snapshot"

def month_start(d): return d.replace(day=1)
def next_month(d): return (month_start(d) + timedelta(days=32)).replace(day=1)
def month_end(d): return next_month(d) - timedelta(days=1)

# the months list is the ONLY difference between backfill and daily
CURRENT_MONTH = month_start(RUN_DATE)
if MODE == "daily":
    months = [(CURRENT_MONTH, RUN_DATE)]
else:
    m = month_start(spark.table(FACT).agg(F.min("business_date")).first()[0])
    months = []
    while m < CURRENT_MONTH:
        months.append((m, month_end(m)))
        m = next_month(m)
    months.append((CURRENT_MONTH, RUN_DATE))
FIRST_MONTH = months[0][0]
print(f"[PARAMS] run_date={RUN_DATE} mode={MODE} months={len(months)} "
      f"range={FIRST_MONTH}..{CURRENT_MONTH}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SNAPSHOT} (
  snapshot_month DATE, as_of_date DATE, user_id STRING,
  signup_date DATE, first_order_date DATE, tenure_days INT,
  is_loyalty_member BOOLEAN, home_restaurant_id STRING,
  total_orders INT, total_spent DECIMAL(14,2), aov DECIMAL(12,2), clv_tier STRING,
  expected_monthly_value DECIMAL(12,2), predicted_clv_12m DECIMAL(12,2),
  orders_last_12m INT, spend_last_12m DECIMAL(12,2),
  r_score INT, f_score INT, m_score INT, rfm_segment STRING,
  last_order_date DATE, days_since_last_order INT, avg_gap_days DECIMAL(10,2),
  spend_last_3m DECIMAL(12,2), spend_prior_3m DECIMAL(12,2), spend_change_pct DECIMAL(10,4),
  churn_status STRING, built_at TIMESTAMP)
USING iceberg
PARTITIONED BY (snapshot_month)
LOCATION 's3://ltv-gold-dea/customer_profile_snapshot'
TBLPROPERTIES ('format-version'='2')""")

# Lineage columns (schema evolution)
if "model_version" not in spark.table(SNAPSHOT).columns:
    spark.sql(f"ALTER TABLE {SNAPSHOT} ADD COLUMNS (model_version STRING, model_calibration_month DATE)")
    
if "is_suspected_business" not in spark.table(SNAPSHOT).columns:
    spark.sql(f"ALTER TABLE {SNAPSHOT} ADD COLUMNS (is_suspected_business BOOLEAN)")

# the model comes from the params table, not from code
model = (spark.table(PARAMS)
         .filter((F.col("model_version") == MODEL_VERSION) &
                 (F.col("calibration_month") == F.lit(PARAM_CALIB)))
         .select(F.col("churn_status").alias("m_status"), "tenure_min_months",
                 "tenure_max_months", "months_floor", "factor")
         .cache())
n_factors = model.count()
if n_factors == 0:
    raise ValueError(f"No factors for {MODEL_VERSION} / {PARAM_CALIB} in {PARAMS}. "
                     "Run ltv-gold-clv-backtest with MODE=calibrate_only first.")
print(f"[MODEL] version={MODEL_VERSION} calibration_month={PARAM_CALIB} factors={n_factors}")

in_range = (F.col("snapshot_month") >= F.lit(FIRST_MONTH)) & (F.col("snapshot_month") <= F.lit(CURRENT_MONTH))

def build():
    months_df = F.broadcast(spark.createDataFrame(months, "snapshot_month DATE, as_of_date DATE"))
    d, a = F.col("business_date"), F.col("as_of_date")

    # each month sees only activity up to its as_of_date
    hist = spark.table(FACT).join(months_df, d <= a)

    in_12m = d > F.add_months(a, -12)
    in_3m = d > F.add_months(a, -3)
    in_prior_3m = (d > F.add_months(a, -6)) & ~in_3m
    def sum_if(cond, c):
        return F.sum(F.when(cond, F.col(c)).otherwise(F.lit(0)))

    base = hist.groupBy("snapshot_month", "as_of_date", "user_id").agg(
        F.min(d).alias("first_order_date"),
        F.max(d).alias("last_order_date"),
        F.sum("orders").alias("total_orders"),
        F.sum("revenue").alias("total_spent"),
        sum_if(in_12m, "orders").alias("orders_last_12m"),
        sum_if(in_12m, "revenue").alias("spend_last_12m"),
        sum_if(in_3m, "revenue").alias("spend_last_3m"),
        sum_if(in_prior_3m, "revenue").alias("spend_prior_3m"),
        (F.sum("loyalty_orders") > 0).alias("is_loyalty_member"),   # As-of loyalty
        (F.sum("orders") / F.count("*")).alias("orders_per_purchase_day"),   # As-of evidence
        F.max("restaurants_visited").alias("max_stores_in_one_day"))

    # as-of home restaurant (same tie-break as dim_customer)
    per_store = (spark.table(ORDERS).filter(~F.col("is_anonymous"))
                 .join(months_df, d <= a)
                 .groupBy("snapshot_month", "user_id", "restaurant_id")
                 .agg(F.count("*").alias("orders_here"), F.max("order_ts_utc").alias("latest_here")))
    best = Window.partitionBy("snapshot_month", "user_id").orderBy(
        F.desc("orders_here"), F.desc("latest_here"), F.asc("restaurant_id"))
    home = (per_store.withColumn("rn", F.row_number().over(best)).filter("rn = 1")
            .select("snapshot_month", "user_id", F.col("restaurant_id").alias("home_restaurant_id")))

    signup = spark.table(DIM_CUSTOMER).select("user_id", F.to_date("signup_ts").alias("signup_date"))

    p = (base.join(home, ["snapshot_month", "user_id"], "left")
         .join(signup, "user_id", "left")
         .withColumn("is_suspected_business",
             (F.col("orders_per_purchase_day") >= BIZ_OPD) | (F.col("max_stores_in_one_day") >= BIZ_STORES))
         .withColumn("tenure_days", F.datediff(a, "first_order_date"))
         .withColumn("days_since_last_order", F.datediff(a, "last_order_date"))
         .withColumn("aov", F.when(F.col("orders_last_12m") > 0,
                                   F.col("spend_last_12m") / F.col("orders_last_12m")))
         .withColumn("avg_gap_days", F.when(F.col("total_orders") > 1,
                     F.datediff("last_order_date", "first_order_date") / (F.col("total_orders") - 1)))
         .withColumn("spend_change_pct", F.when(F.col("spend_prior_3m") > 0,   # ratio: 0.25 = +25%
                     (F.col("spend_last_3m") - F.col("spend_prior_3m")) / F.col("spend_prior_3m")))
         .withColumn("churn_status",
                     F.when(F.col("days_since_last_order") <= 45, "Active")
                      .when(F.col("days_since_last_order") <= 90, "At risk")
                      .otherwise("Churned")))

    # Predicted CLV from the chosen calibrated model
    p = (p.withColumn("tenure_months", F.months_between(a, F.col("first_order_date")))
          .join(F.broadcast(model),
                (F.col("churn_status") == F.col("m_status")) &
                (F.col("tenure_months") >= F.col("tenure_min_months")) &
                (F.col("tenure_max_months").isNull() | (F.col("tenure_months") < F.col("tenure_max_months"))),
                "left"))
    months_active = F.greatest(F.col("months_floor"), F.least(F.lit(12.0), F.col("tenure_months")))
    p = (p.withColumn("expected_monthly_value", F.col("spend_last_12m") / months_active)
          .withColumn("predicted_clv_12m", F.col("expected_monthly_value") * 12 * F.col("factor")))

    # CLV tier: ranked separately per population (Idea 1)
    biz = F.col("is_suspected_business")
    p = (p.withColumn("spend_rank", F.percent_rank().over(
            Window.partitionBy("snapshot_month", "is_suspected_business").orderBy("total_spent")))
          .withColumn("clv_tier", F.when(biz, "Business")
                                   .when(F.col("spend_rank") >= 0.8, "High")
                                   .when(F.col("spend_rank") < 0.2, "Low").otherwise("Medium")))

    # RFM: ranked only among customers with an order in the last 12 months
    recent = F.col("orders_last_12m") > 0
    rfm_group = Window.partitionBy("snapshot_month", recent, biz)
    def score(order_by):
        rank = F.percent_rank().over(rfm_group.orderBy(order_by))
        return F.when(recent & ~biz, F.least(F.lit(5), F.floor(rank * 5) + 1)).cast("int")
    p = (p.withColumn("r_score", score(F.desc("days_since_last_order")))   # fewer days -> 5
          .withColumn("f_score", score(F.asc("orders_last_12m")))
          .withColumn("m_score", score(F.asc("spend_last_12m"))))

    r, f, m = F.col("r_score"), F.col("f_score"), F.col("m_score")
    high_scores = (r >= 4) & (f >= 4) & (m >= 4)
    is_active = F.col("churn_status") == "Active"
    p = p.withColumn("rfm_segment",                                   # first match wins
        F.when(biz, "Business")
         .when(F.datediff(a, "first_order_date") < 30, "New")
         .when(~recent, "Lapsed")
         .when(high_scores & is_active, "VIP")
         .when(high_scores, "Churn risk")          # Option A: valuable but slipping away
         .when((r <= 2) & (f <= 2), "Churn risk")
         .otherwise("Regular"))

    final = p.select(
        "snapshot_month", "as_of_date", "user_id", "signup_date", "first_order_date",
        F.col("tenure_days").cast("int"), "is_loyalty_member", "home_restaurant_id", "is_suspected_business",
        F.col("total_orders").cast("int"), F.col("total_spent").cast("decimal(14,2)"),
        F.col("aov").cast("decimal(12,2)"), "clv_tier",
        F.col("expected_monthly_value").cast("decimal(12,2)"),
        F.col("predicted_clv_12m").cast("decimal(12,2)"),
        F.col("orders_last_12m").cast("int"), F.col("spend_last_12m").cast("decimal(12,2)"),
        "r_score", "f_score", "m_score", "rfm_segment",
        "last_order_date", F.col("days_since_last_order").cast("int"),
        F.col("avg_gap_days").cast("decimal(10,2)"),
        F.col("spend_last_3m").cast("decimal(12,2)"), F.col("spend_prior_3m").cast("decimal(12,2)"),
        F.col("spend_change_pct").cast("decimal(10,4)"), "churn_status",
        F.lit(MODEL_VERSION).alias("model_version"), F.lit(PARAM_CALIB).alias("model_calibration_month"),
        F.current_timestamp().alias("built_at"))

    final.writeTo(SNAPSHOT).overwrite(in_range)   # identity partitions -> whole-partition replace

    # ---------------- checks ----------------
    snap = spark.table(SNAPSHOT)
    rows = snap.count()
    keys = snap.select("snapshot_month", "user_id").distinct().count()
    if rows != keys:
        raise ValueError(f"Grain broken: {rows} rows vs {keys} (snapshot_month, user_id)")

    leaks = snap.filter((F.col("last_order_date") > F.col("as_of_date")) |
                        (F.col("first_order_date") > F.col("as_of_date"))).count()
    if leaks:
        raise ValueError(f"Point-in-time violated: {leaks} rows use data after their as_of_date")

    cur = snap.filter(F.col("snapshot_month") == F.lit(CURRENT_MONTH))
    cur_customers = cur.count()
    exp_customers = spark.table(DIM_CUSTOMER).filter(F.col("first_order_date") <= F.lit(RUN_DATE)).count()
    cur_spent = cur.agg(F.sum("total_spent")).first()[0]
    fact_spent = spark.table(FACT).filter(F.col("business_date") <= F.lit(RUN_DATE)).agg(F.sum("revenue")).first()[0]
    pred = cur.agg(F.sum("predicted_clv_12m")).first()[0]
    print(f"[SNAPSHOT] total_rows={rows} months_in_table={snap.select('snapshot_month').distinct().count()} "
          f"leaks={leaks}")
    print(f"[CURRENT] month={CURRENT_MONTH} customers={cur_customers} expected={exp_customers} "
          f"total_spent={cur_spent} fact_revenue={fact_spent} predicted_clv_12m_sum={pred}")
    if cur_customers != exp_customers or cur_spent != fact_spent:
        raise ValueError("Current snapshot does not reconcile with dim_customer / fact")
        
    unmatched = snap.filter(in_range & F.col("predicted_clv_12m").isNull()).count()
    print(f"[MODEL_CHECK] rows_without_factor={unmatched}")
    
    cur_biz = cur.filter("is_suspected_business").count()
    dim_biz = spark.table(DIM_CUSTOMER).filter("is_suspected_business").count()
    print(f"[BUSINESS] current_month_flagged={cur_biz} dim_customer_flagged={dim_biz}")
    
    if unmatched:
        raise ValueError("Some rows matched no factor row; check tenure ranges in clv_model_params")

    for c in ["clv_tier", "churn_status", "rfm_segment"]:
        cur.groupBy(c).count().orderBy(c).show()
    
    # Option A check
    vip_like_not_active = cur.filter((F.col("r_score") >= 4) & (F.col("f_score") >= 4) &
                                     (F.col("m_score") >= 4) & (F.col("churn_status") != "Active")).count()
    contradictions = cur.filter((F.col("rfm_segment") == "VIP") & (F.col("churn_status") != "Active")).count()
    print(f"[SEGMENT_RULE] high_scorers_not_active={vip_like_not_active} vip_not_active={contradictions}")

    top = cur.orderBy(F.desc("total_spent"), "user_id").first()["user_id"]
    print(f"[EVOLUTION] top customer {top}")
    (snap.filter(F.col("user_id") == top)
         .select("snapshot_month", "total_spent", "spend_last_12m", "predicted_clv_12m",
                 "churn_status", "rfm_segment", "clv_tier")
         .orderBy("snapshot_month").show(60, truncate=False))

    return {"read": len(months), "written": snap.filter(in_range).count(), "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], RUN_DATE, "customer_profile_snapshot", build)
job.commit()