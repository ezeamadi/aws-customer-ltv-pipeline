"""
Daily extract from SQL Server to Bronze: full or incremental (logical day + lookback window),
plus a full key snapshot used for delete detection. One audited step per table.
Reads:  SQL Server via the Glue JDBC connection (VPC)
Writes: s3://<bronze>/<table>/load_date=<RUN_DATE>/ (Parquet); checks source = extracted = written
"""

import sys
from datetime import date, datetime, timedelta
from pyspark.sql import functions as F
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME", "RUN_DATE", "MODE", "LOOKBACK_HOURS", "DB_HOST", "DB_SECRET_ARN", "BRONZE_BUCKET"])

sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

# Cast parameters first
RUN_DATE = date.fromisoformat(args["RUN_DATE"])
MODE = args["MODE"]
LOOKBACK_HOURS = int(args["LOOKBACK_HOURS"])
BRONZE = args["BRONZE_BUCKET"]
if MODE not in ("full", "incremental"):
    raise ValueError(f"MODE must be 'full' or 'incremental', got '{MODE}'")

day_start = datetime(RUN_DATE.year, RUN_DATE.month, RUN_DATE.day) # logical day, UTC
WINDOW_START = day_start - timedelta(hours=LOOKBACK_HOURS)
WINDOW_END = day_start + timedelta(days=1)
ws, we = WINDOW_START.strftime("%Y-%m-%d %H:%M:%S"), WINDOW_END.strftime("%Y-%m-%d %H:%M:%S")
print(f"[PARAMS] run_date={RUN_DATE} mode={MODE} lookback_hours={LOOKBACK_HOURS} "
      f"window=[{ws}, {we})" + (" (ignored in full mode)" if MODE == "full" else ""))

creds = lc.get_db_credentials(args["DB_SECRET_ARN"])
user, password = (creds["username"], creds["password"]) if isinstance(creds, dict) else creds
URL = lc.sqlserver_url(args["DB_HOST"], "ltv_source")

def jdbc(query):
    return (spark.read.format("jdbc")
            .option("url", URL).option("query", query)
            .option("user", user).option("password", password)
            .option("driver", lc.SQLSERVER_DRIVER).option("fetchsize", "10000")
            .load())

window_where = f"i.CREATION_TIME_UTC >= '{ws}' AND i.CREATION_TIME_UTC < '{we}'"
EXTRACTS = {
    "order_items":
        "SELECT i.* FROM dbo.order_items i"
        + ("" if MODE == "full" else f" WHERE {window_where}"),
    "order_item_options":
        ("SELECT o.*, CAST(NULL AS DATETIME2(3)) AS PARENT_CREATION_TIME_UTC FROM dbo.order_item_options o"
         if MODE == "full" else
         "SELECT o.*, i.CREATION_TIME_UTC AS PARENT_CREATION_TIME_UTC "
         "FROM dbo.order_item_options o JOIN dbo.order_items i ON o.LINEITEM_ID = i.LINEITEM_ID "
         f"WHERE {window_where}"),
    "order_items_keys":  # always a full key snapshot
        "SELECT LINEITEM_ID FROM dbo.order_items WHERE LINEITEM_ID IS NOT NULL",
    "date_dim":
        "SELECT * FROM dbo.date_dim",
}

def add_metadata(df):
    window_ts = lambda v: F.lit(v).cast("timestamp") if MODE == "incremental" else F.lit(None).cast("timestamp")
    return (df.withColumn("_run_date", F.lit(args["RUN_DATE"]))       # unchanged type, so Silver is unaffected
              .withColumn("_extract_mode", F.lit(MODE))
              .withColumn("_window_start", window_ts(WINDOW_START))   # real timestamps now
              .withColumn("_window_end", window_ts(WINDOW_END))
              .withColumn("_extracted_at", F.current_timestamp()))

def make_step(table, query):
    def step():
        source_n = jdbc(f"SELECT COUNT(*) AS n FROM ({query}) q").first()["n"]
        df = add_metadata(jdbc(query)).cache()
        extracted = df.count()
        path = f"s3://{BRONZE}/{table}/load_date={RUN_DATE}/"
        df.write.mode("overwrite").parquet(path)    # overwrite = rerun-safe drawer
        written = spark.read.parquet(path).count()
        df.unpersist()
        print(f"[EXTRACT] table={table} source={source_n} extracted={extracted} written={written}")
        if not (source_n == extracted == written):    
            raise ValueError(f"{table}: source={source_n} extracted={extracted} written={written}")
        return {"read": source_n, "written": written, "rejected": 0}
    return step

for table, query in EXTRACTS.items():     # One audited step per table
    lc.audited(spark, run_id, args["JOB_NAME"], RUN_DATE, f"bronze.{table}", make_step(table, query))
job.commit()