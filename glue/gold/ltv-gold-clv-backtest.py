"""
Validate and calibrate predicted CLV. MODE=backtest: measure factors on an earlier cutoff and score
model variants against actual next-12-month spend (bias, WAPE, top-20% capture, by group).
MODE=calibrate_only: measure status x tenure factors on one month for production use.
Reads:  ltv_gold.customer_profile_snapshot, ltv_gold.fact_customer_daily_activity
Writes: ltv_gold.clv_backtest, ltv_gold.clv_model_params (delete-then-append, rerun-safe)
"""

import sys
from datetime import date
from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F, Window
import ltv_common as lc 

args = getResolvedOptions(sys.argv, ["JOB_NAME", "MODE", "CUTOFF_MONTH", "CALIBRATION_MONTH", "MIN_CELL", "POPULATION"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

MODE = args["MODE"]
CUTOFF = date.fromisoformat(args["CUTOFF_MONTH"])
CALIB = date.fromisoformat(args["CALIBRATION_MONTH"])
MIN_CELL = int(args["MIN_CELL"])
if MODE not in ("backtest", "calibrate_only"):
    raise ValueError(f"MODE must be 'backtest' or 'calibrate_only', got '{MODE}'")
if MODE == "backtest" and CALIB >= CUTOFF:
    raise ValueError("In backtest mode, CALIBRATION_MONTH must be earlier than CUTOFF_MONTH")
print(f"[PARAMS] mode={MODE} calibration_month={CALIB} min_cell={MIN_CELL} "
      f"cutoff_month={CUTOFF if MODE == 'backtest' else 'ignored'}")
      
POPULATION = args["POPULATION"]
if POPULATION not in ("all", "individuals"):
    raise ValueError(f"POPULATION must be 'all' or 'individuals', got '{POPULATION}'")
print(f"[POPULATION_RULE] population={POPULATION}")

SNAPSHOT = f"{lc.CATALOG}.ltv_gold.customer_profile_snapshot"
FACT = f"{lc.CATALOG}.ltv_gold.fact_customer_daily_activity"
RESULTS = f"{lc.CATALOG}.ltv_gold.clv_backtest"
PARAMS = f"{lc.CATALOG}.ltv_gold.clv_model_params"

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {RESULTS} (
  cutoff_month DATE, calibration_month DATE, model_version STRING,
  group_type STRING, group_value STRING, customers BIGINT,
  predicted DECIMAL(14,2), actual DECIMAL(14,2),
  wape DOUBLE, bias DOUBLE, return_rate DOUBLE, top20_capture DOUBLE,
  horizon_coverage DOUBLE, built_at TIMESTAMP)
USING iceberg LOCATION 's3://ltv-gold-dea/clv_backtest'
TBLPROPERTIES ('format-version'='2')""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {PARAMS} (
  model_version STRING, calibration_month DATE, churn_status STRING, tenure_bucket STRING,
  factor DOUBLE, customers BIGINT, source STRING, created_at TIMESTAMP)
USING iceberg LOCATION 's3://ltv-gold-dea/clv_model_params'
TBLPROPERTIES ('format-version'='2')""")

# The params table carries the whole model definition
if "months_floor" not in spark.table(PARAMS).columns:
    spark.sql(f"ALTER TABLE {PARAMS} ADD COLUMNS "
              "(months_floor DOUBLE, tenure_min_months DOUBLE, tenure_max_months DOUBLE)")

BUCKETS = [(1, "00-01m"), (2, "01-02m"), (3, "02-03m"), (6, "03-06m"),
           (9, "06-09m"), (12, "09-12m"), (18, "12-18m")]
BUCKET_ROWS, lower = [], 0.0
for upper, label in BUCKETS:
    BUCKET_ROWS.append((label, lower, float(upper)))
    lower = float(upper)
BUCKET_ROWS.append(("18m+", lower, None))     # open-ended top bucket
BUCKET_DF = spark.createDataFrame(
    BUCKET_ROWS, "tenure_bucket STRING, tenure_min_months DOUBLE, tenure_max_months DOUBLE")

def tenure_bucket_col():
    months = F.months_between("as_of_date", "first_order_date")
    expr = F.lit("18m+")
    for upper, label in reversed(BUCKETS):
        expr = F.when(months < upper, label).otherwise(expr)
    return expr

fact = spark.table(FACT)
DATA_END = fact.agg(F.max("business_date")).first()[0]
v1_factor = (F.when(F.col("churn_status") == "Active", 1.0)
              .when(F.col("churn_status") == "At risk", 0.5).otherwise(0.0))

def with_outcomes(month):
    snap = spark.table(SNAPSHOT).filter(F.col("snapshot_month") == F.lit(month))
    if POPULATION == "individuals":
        snap = snap.filter(~F.col("is_suspected_business"))
    
    as_of = snap.select("as_of_date").first()[0]
    full_end = spark.sql(f"SELECT add_months(DATE'{as_of}', 12) AS d").first()["d"]
    horizon_end = min(full_end, DATA_END)
    coverage = (horizon_end - as_of).days / (full_end - as_of).days
    actual = (fact.filter((F.col("business_date") > F.lit(as_of)) &
                          (F.col("business_date") <= F.lit(horizon_end)))
              .groupBy("user_id").agg(F.sum("revenue").alias("actual_spend")))
    tenure = F.months_between("as_of_date", "first_order_date")
    def run_rate(floor):
        return F.col("spend_last_12m").cast("double") / F.greatest(F.lit(floor), F.least(F.lit(12.0), tenure)) * 12
    df = (snap.join(actual, "user_id", "left")
          .withColumn("actual_12m", F.coalesce(F.col("actual_spend").cast("double"), F.lit(0.0)))
          .withColumn("run_rate_12m", run_rate(1.0))
          .withColumn("run_rate_floor3", run_rate(3.0))
          .withColumn("tenure_bucket", tenure_bucket_col())
          .cache())
    print(f"[HORIZON] month={month} as_of={as_of} horizon_end={horizon_end} coverage={coverage:.4f}")
    return df, coverage

calib, CALIB_COVERAGE = with_outcomes(CALIB)

def measure(base_col, by):
    """factor = actual / (run-rate x horizon coverage), among customers whose base > 0"""
    return (calib.filter(F.col(base_col) > 0).groupBy(*by)
            .agg((F.sum("actual_12m") / (F.sum(base_col) * F.lit(CALIB_COVERAGE))).alias("factor"),
                 F.count("*").alias("customers")))

def factor_table(model_version, base_col, by_tenure, months_floor):
    status = measure(base_col, ["churn_status"])
    if not by_tenure:
        t = status.select("churn_status", F.lit("all").alias("tenure_bucket"),
                          F.lit(0.0).alias("tenure_min_months"),
                          F.lit(None).cast("double").alias("tenure_max_months"),
                          "factor", "customers", F.lit("status").alias("source"))
    else:
        cells = measure(base_col, ["churn_status", "tenure_bucket"])
        grid = (status.select("churn_status", F.col("factor").alias("status_factor"))
                .crossJoin(BUCKET_DF))
        t = (grid.join(cells, ["churn_status", "tenure_bucket"], "left")
             .withColumn("customers", F.coalesce("customers", F.lit(0)))
             .withColumn("source", F.when(F.col("customers") >= MIN_CELL, "cell")
                                    .otherwise("status_fallback"))
             .withColumn("factor", F.when(F.col("source") == "cell", F.col("factor"))
                                    .otherwise(F.col("status_factor")))
             .select("churn_status", "tenure_bucket", "tenure_min_months", "tenure_max_months",
                     "factor", "customers", "source"))
    return t.select(F.lit(model_version).alias("model_version"), "*",
                    F.lit(months_floor).alias("months_floor"))

SUFFIX = "_indiv" if POPULATION == "individuals" else ""
BASE_MODELS = {  # name: (base column, by tenure?, months floor)
    "v1_calibrated":    ("run_rate_12m", False, 1.0),
    "v1_tenure":        ("run_rate_12m", True, 1.0),
    "v1_tenure_floor3": ("run_rate_floor3", True, 3.0),
}
MODELS = {f"{name}{SUFFIX}": spec for name, spec in BASE_MODELS.items()}
tables = {name: factor_table(name, base, by_t, floor).cache()
          for name, (base, by_t, floor) in MODELS.items()}

print(f"[CALIBRATION] month={CALIB} (cells < MIN_CELL fall back to status; fb = fallback)")
for name in list(MODELS)[1:]:
    (tables[name].groupBy("tenure_bucket").pivot("churn_status", ["Active", "At risk", "Churned"])
        .agg(F.first(F.concat(F.format_number("factor", 3), F.lit(" (n="), F.col("customers").cast("string"),
                              F.when(F.col("source") == "status_fallback", F.lit(",fb)")).otherwise(F.lit(")")))))
        .orderBy("tenure_bucket").withColumnRenamed("tenure_bucket", name).show(truncate=False))

def write_params():
    model_names = list(MODELS)
    params = tables[model_names[0]]
    for name in model_names[1:]:
        params = params.unionByName(tables[name])
    rows = params.select("model_version", F.lit(CALIB).alias("calibration_month"), "churn_status",
                         "tenure_bucket", "factor", F.col("customers").cast("bigint"), "source",
                         F.current_timestamp().alias("created_at"), "months_floor",
                         "tenure_min_months", "tenure_max_months")

    # ...then delete-and-append, the only part that changes the table
    names = ", ".join(f"'{n}'" for n in model_names)
    spark.sql(f"DELETE FROM {PARAMS} WHERE calibration_month = DATE'{CALIB}' AND model_version IN ({names})")
    rows.writeTo(PARAMS).append()

    n = rows.count()
    fallbacks = rows.filter("source = 'status_fallback'").count()
    print(f"[PARAMS_WRITTEN] calibration_month={CALIB} rows={n} fallback_cells={fallbacks}")
    return n

def build():
    test, coverage = with_outcomes(CUTOFF)
    test = (test.withColumn("baseline", F.col("spend_last_12m").cast("double") * coverage)
                .withColumn("v1", F.col("run_rate_12m") * v1_factor * coverage))   # Idea 5: from formula
    for name, (base, by_tenure, _) in MODELS.items():
        keys = ["churn_status", "tenure_bucket"] if by_tenure else ["churn_status"]
        f = tables[name].select(*keys, F.col("factor").alias("f"))
        test = (test.join(F.broadcast(f), keys, "left")
                    .withColumn(name, F.col(base) * F.coalesce(F.col("f"), F.lit(0.0)) * coverage)
                    .drop("f"))
    test = test.cache()
    variants = ["baseline", "v1"] + list(MODELS)

    def summarize(pred, group_type, group_col=None):
        gv = F.col(group_col).cast("string") if group_col else F.lit("all")
        return (test.select(F.lit(pred).alias("model_version"), F.lit(group_type).alias("group_type"),
                            gv.alias("group_value"), F.col(pred).alias("p"), "actual_12m")
                .groupBy("model_version", "group_type", "group_value")
                .agg(F.count("*").alias("customers"),
                     F.sum("p").alias("predicted"), F.sum("actual_12m").alias("actual"),
                     (F.sum(F.abs(F.col("p") - F.col("actual_12m"))) / F.sum("actual_12m")).alias("wape"),
                     ((F.sum("p") - F.sum("actual_12m")) / F.sum("actual_12m")).alias("bias"),
                     F.avg((F.col("actual_12m") > 0).cast("double")).alias("return_rate")))

    def top20_capture(pred):
        ranked = test.withColumn("pr", F.percent_rank().over(Window.orderBy(F.desc(pred), "user_id")))
        top = ranked.filter("pr < 0.2").agg(F.sum("actual_12m")).first()[0]
        return float(top) / float(test.agg(F.sum("actual_12m")).first()[0])

    parts = [summarize(v, "all") for v in variants]
    for v in variants:
        parts += [summarize(v, "churn_status", "churn_status"),
                  summarize(v, "tenure_bucket", "tenure_bucket")]
    summary = parts[0]
    for part in parts[1:]:
        summary = summary.unionByName(part)

    capture = spark.createDataFrame([(v, top20_capture(v)) for v in variants],
                                    "model_version STRING, top20_capture DOUBLE")
    result = (summary.join(capture.withColumn("group_type", F.lit("all")),
                           ["model_version", "group_type"], "left")
              .select(F.lit(CUTOFF).alias("cutoff_month"), F.lit(CALIB).alias("calibration_month"),
                      "model_version", "group_type", "group_value", "customers",
                      F.col("predicted").cast("decimal(14,2)"), F.col("actual").cast("decimal(14,2)"),
                      "wape", "bias", "return_rate", "top20_capture",
                      F.lit(coverage).alias("horizon_coverage"), F.current_timestamp().alias("built_at")))

    spark.sql(f"DELETE FROM {RESULTS} WHERE cutoff_month = DATE'{CUTOFF}'")
    result.writeTo(RESULTS).append()
    write_params()

    out = spark.table(RESULTS).filter(F.col("cutoff_month") == F.lit(CUTOFF))
    print("[OVERALL]")
    (out.filter("group_type = 'all'")
        .select("model_version", "predicted", "actual", F.round("bias", 3).alias("bias"),
                F.round("wape", 3).alias("wape"), F.round("top20_capture", 3).alias("top20_capture"))
        .orderBy(F.abs(F.col("bias"))).show(truncate=False))
    return {"read": test.count(), "written": result.count(), "rejected": 0}

def calibrate_only():
    return {"read": calib.count(), "written": write_params(), "rejected": 0}

if MODE == "backtest":
    lc.audited(spark, run_id, args["JOB_NAME"], CUTOFF, "clv_backtest", build)
else:
    lc.audited(spark, run_id, args["JOB_NAME"], CALIB, "clv_model_params", calibrate_only)
job.commit()