"""
Build the Type-1 dimensions. dim_customer: signup date decoded from the ObjectId, first/last order,
loyalty membership, deterministic home restaurant, suspected-business flag with its evidence.
dim_restaurant: onboarding date, active days, primary app.
Reads:  ltv_silver.orders
Writes: ltv_silver.dim_customer, ltv_silver.dim_restaurant (replaced)
"""

import sys
from pyspark.sql import functions as F, Window
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME", "BIZ_ORDERS_PER_DAY", "BIZ_STORES_PER_DAY"])
BIZ_OPD = float(args["BIZ_ORDERS_PER_DAY"])
BIZ_STORES = int(args["BIZ_STORES_PER_DAY"])

sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

ORDERS = f"{lc.CATALOG}.ltv_silver.orders"
DIM_CUSTOMER = f"{lc.CATALOG}.ltv_silver.dim_customer"
DIM_RESTAURANT = f"{lc.CATALOG}.ltv_silver.dim_restaurant"
OBJECT_ID = r"^[0-9a-f]{24}$"

def objectid_ts(col):
    """If the value is a real ObjectId, its first 8 hex characters = seconds since 1970 (UTC)."""
    return F.when(F.lower(col).rlike(OBJECT_ID),
                  F.timestamp_seconds(F.conv(F.substring(col, 1, 8), 16, 10).cast("long")))

orders = spark.table(ORDERS).cache()

# ======================= dim_customer =======================
def build_customers():
    known = orders.filter(~F.col("is_anonymous"))

    base = known.groupBy("user_id").agg(
        F.min("order_ts_utc").alias("first_order_ts"),
        F.max("order_ts_utc").alias("last_order_ts"),
        F.min("business_date").alias("first_order_date"),
        F.max("business_date").alias("last_order_date"),
        F.max(F.col("is_loyalty").cast("int")).cast("boolean").alias("is_loyalty_member"),
        F.min(F.when(F.col("is_loyalty"), F.col("business_date"))).alias("first_loyalty_date"))

    # Home restaurant with a deterministic tie-break
    per_store = (known.groupBy("user_id", "restaurant_id")
                 .agg(F.count("*").alias("orders_here"), F.max("order_ts_utc").alias("latest_here")))
    best_first = Window.partitionBy("user_id").orderBy(
        F.desc("orders_here"), F.desc("latest_here"), F.asc("restaurant_id"))
    home = (per_store.withColumn("rank", F.row_number().over(best_first))
            .filter("rank = 1")
            .select("user_id", F.col("restaurant_id").alias("home_restaurant_id")))

    # Business-account evidence, kept as columns
    per_day = known.groupBy("user_id", "business_date").agg(
        F.count("*").alias("d_orders"), F.countDistinct("restaurant_id").alias("d_stores"))
    biz = (per_day.groupBy("user_id")
           .agg((F.sum("d_orders") / F.count("*")).alias("orders_per_purchase_day"),
                F.max("d_stores").alias("max_stores_in_one_day"))
           .withColumn("is_suspected_business",
                       (F.col("orders_per_purchase_day") >= BIZ_OPD) |
                       (F.col("max_stores_in_one_day") >= BIZ_STORES)))

    dim = (base.join(home, "user_id", "left")
           .join(biz, "user_id", "left")
           .withColumn("signup_ts", objectid_ts(F.col("user_id")))
           .select("user_id", "signup_ts", "first_order_ts", "last_order_ts", "first_order_date", "last_order_date",
                   "is_loyalty_member", "first_loyalty_date", "home_restaurant_id", 
                   F.round("orders_per_purchase_day", 2).alias("orders_per_purchase_day"),
                   F.col("max_stores_in_one_day").cast("int"), "is_suspected_business"))

    # Type 1 -> rebuild
    dim.writeTo(DIM_CUSTOMER).using("iceberg").tableProperty("format-version", "2").createOrReplace()

    # Checks
    t = spark.table(DIM_CUSTOMER)
    customers = t.count()
    distinct_users = known.select("user_id").distinct().count()
    undecodable = t.filter(F.col("signup_ts").isNull()).count()
    signup_after_first_order = t.filter(
        F.col("signup_ts") > F.col("first_order_ts") + F.expr("INTERVAL 1 DAY")).count()
    members = t.filter("is_loyalty_member").count()
    print(f"[DIM_CUSTOMER] customers={customers} distinct_user_ids={distinct_users} "
          f"loyalty_members={members} undecodable_ids={undecodable} "
          f"signup_after_first_order={signup_after_first_order}")
    
    flagged = t.filter("is_suspected_business").count()
    print(f"[BUSINESS] flagged={flagged} thresholds: orders_per_day>={BIZ_OPD} or stores_in_one_day>={BIZ_STORES}")
    
    print("Signup year of customers (decoded from USER_ID):")
    t.groupBy(F.year("signup_ts").alias("signup_year")).count().orderBy("signup_year").show()

    if customers != distinct_users:
        raise ValueError("dim_customer must have exactly one row per customer")
    return {"read": known.count(), "written": customers, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], None, "dim_customer", build_customers)

# ======================= dim_restaurant =======================
def build_restaurants():
    per_app = orders.groupBy("restaurant_id", "app_name").agg(F.count("*").alias("orders_on_app"))
    best_app = Window.partitionBy("restaurant_id").orderBy(F.desc("orders_on_app"), F.asc("app_name"))
    primary_app = (per_app.withColumn("rank", F.row_number().over(best_app))
                   .filter("rank = 1")
                   .select("restaurant_id", F.col("app_name").alias("primary_app_name")))

    base = orders.groupBy("restaurant_id").agg(
        F.min("business_date").alias("first_order_date"),
        F.max("business_date").alias("last_order_date"),
        F.countDistinct("business_date").alias("active_days"))

    dim = (base.join(primary_app, "restaurant_id", "left")
           .withColumn("created_ts", objectid_ts(F.col("restaurant_id")))
           .select("restaurant_id", "primary_app_name", "created_ts",
                   "first_order_date", "last_order_date", "active_days"))

    dim.writeTo(DIM_RESTAURANT).using("iceberg").tableProperty("format-version", "2").createOrReplace()

    t = spark.table(DIM_RESTAURANT)
    n = t.count()
    print(f"[DIM_RESTAURANT] restaurants={n}")
    t.orderBy("first_order_date").show(50, truncate=False)
    return {"read": orders.count(), "written": n, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], None, "dim_restaurant", build_restaurants)
job.commit()