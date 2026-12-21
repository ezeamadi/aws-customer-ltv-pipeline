"""
Generate the calendar (ISO weeks, US federal holidays with the observed-day rule)
and compare it with the source's 2023-only date_dim.
Reads:  Bronze date_dim (for the comparison)
Writes: ltv_silver.dim_date (replaced)
"""

import sys
from datetime import date, timedelta
from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F
import ltv_common as lc

args = getResolvedOptions(sys.argv, ["JOB_NAME", "START_DATE", "END_DATE", "BRONZE_BUCKET"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

START = date.fromisoformat(args["START_DATE"])
END = date.fromisoformat(args["END_DATE"])
TABLE = f"{lc.CATALOG}.ltv_silver.dim_date"

# ---------- US federal holidays, computed from their rules ----------
def nth_weekday(year, month, weekday, n):
    """The n-th given weekday of a month (Monday=0). n = -1 means the last one."""
    if n > 0:
        d = date(year, month, 1)
        d += timedelta(days=(weekday - d.weekday()) % 7)
        return d + timedelta(weeks=n - 1)
    last = date(year + (month == 12), month % 12 + 1, 1) - timedelta(days=1)
    return last - timedelta(days=(last.weekday() - weekday) % 7)

def us_holidays(year):
    fixed = {"New Year's Day": date(year, 1, 1), "Independence Day": date(year, 7, 4),
             "Veterans Day": date(year, 11, 11), "Christmas Day": date(year, 12, 25)}
    if year >= 2021:
        fixed["Juneteenth"] = date(year, 6, 19)
    floating = {
        "Martin Luther King Jr. Day": nth_weekday(year, 1, 0, 3),   # 3rd Monday of January
        "Presidents' Day": nth_weekday(year, 2, 0, 3),              # 3rd Monday of February
        "Memorial Day": nth_weekday(year, 5, 0, -1),                # last Monday of May
        "Labor Day": nth_weekday(year, 9, 0, 1),                    # 1st Monday of September
        "Columbus Day": nth_weekday(year, 10, 0, 2),                # 2nd Monday of October
        "Thanksgiving Day": nth_weekday(year, 11, 3, 4),            # 4th Thursday of November
    }
    result = {d: name for name, d in {**fixed, **floating}.items()}
    for name, d in fixed.items():                                   # observed days
        if d.weekday() == 5:
            result[d - timedelta(days=1)] = f"{name} Observed"      # Saturday -> Friday
        elif d.weekday() == 6:
            result[d + timedelta(days=1)] = f"{name} Observed"      # Sunday -> Monday
    return result

holidays = {}
for y in range(START.year - 1, END.year + 2):     # neighbours too: Jan 1 can be observed on Dec 31
    holidays.update(us_holidays(y))
holidays_df = spark.createDataFrame(
    [(d, n) for d, n in holidays.items() if START <= d <= END],
    "holiday_date DATE, holiday_name STRING")

# ---------- 2. One row per day, with all the calendar columns ----------
days = spark.sql(f"SELECT explode(sequence(DATE'{START}', DATE'{END}', INTERVAL 1 DAY)) AS date")
days = days.withColumn("iso_dow", ((F.dayofweek("date") + 5) % 7) + 1)   # Monday=1 ... Sunday=7

dim = (days
    .join(holidays_df, days.date == holidays_df.holiday_date, "left")
    .select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.dayofmonth("date").alias("day_of_month"),
        F.col("iso_dow").alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
        (F.col("iso_dow") >= 6).alias("is_weekend"),
        F.year(F.expr("date_add(date, 4 - iso_dow)")).alias("iso_year"),   # year of that week's Thursday
        F.weekofyear("date").alias("iso_week"),
        F.col("holiday_name").isNotNull().alias("is_holiday"),
        "holiday_name"))

# ---------- Write (full rebuild = idempotent), with audit ----------
def build():
    dim.writeTo(TABLE).using("iceberg").tableProperty("format-version", "2").createOrReplace()
    n = spark.table(TABLE).count()
    return {"read": n, "written": n, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], None, "dim_date", build)

# ---------- Compare with the provided 2023 calendar from Bronze ----------
bronze = spark.read.parquet(f"s3://{args['BRONZE_BUCKET']}/date_dim/")
latest = bronze.agg(F.max("load_date")).collect()[0][0]
source = (bronze.filter(F.col("load_date") == latest)
          .select(F.to_date("date_key", "dd-MM-yyyy").alias("date"),
                  F.col("is_weekend").alias("src_weekend"),
                  F.col("is_holiday").alias("src_holiday"),
                  F.col("holiday_name").alias("src_holiday_name")))
compared = source.join(spark.table(TABLE), "date", "left")
weekend_diff = compared.filter(F.col("src_weekend") != F.col("is_weekend")).count()
holiday_diff = compared.filter(F.col("src_holiday") != F.col("is_holiday"))
missing = compared.filter(F.col("date_key").isNull()).count()

print(f"[CHECK] source days={source.count()} missing_in_generated={missing} "
      f"weekend_mismatches={weekend_diff} holiday_mismatches={holiday_diff.count()}")
holiday_diff.select("date", "src_holiday_name", "holiday_name").show(truncate=False)
print(f"[DIM_DATE] rows={spark.table(TABLE).count()} from {START} to {END}")

job.commit()