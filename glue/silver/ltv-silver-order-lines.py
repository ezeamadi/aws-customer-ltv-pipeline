"""
Clean one Bronze drawer into Silver order lines: exclude test data, quarantine invalid rows,
subtract bottle deposits from revenue, derive the New York business date, map categories,
HMAC-hash card numbers (salt from SSM), then diff-then-MERGE only new or changed rows.
Reads:  Bronze order_items + order_item_options (one load_date), ltv_silver.ref_category_map
Writes: ltv_silver.order_lines, ltv_silver.quarantine
"""

import sys, hmac, hashlib
from datetime import date
import boto3
from pyspark.sql import functions as F, Window
from pyspark.sql.types import StringType, DecimalType
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME", "LOAD_DATE", "BRONZE_BUCKET", "SALT_PARAM"])

sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

LOAD_DATE = date.fromisoformat(args["LOAD_DATE"])
BRONZE = f"s3://{args['BRONZE_BUCKET']}"
TABLE = f"{lc.CATALOG}.ltv_silver.order_lines"
QUARANTINE = f"{lc.CATALOG}.ltv_silver.quarantine"
CATMAP = f"{lc.CATALOG}.ltv_silver.ref_category_map"
TZ = "America/New_York"
MONEY = DecimalType(10, 2)

# ---------- keyed hash, key never placed in a Spark plan ----------
salt = boto3.client("ssm").get_parameter(
    Name=args["SALT_PARAM"], WithDecryption=True)["Parameter"]["Value"].encode()

@F.udf(StringType())
def hash_card(card):
    return None if card is None else hmac.new(salt, card.encode(), hashlib.sha256).hexdigest()

# ---------- Tables (created once) ----------
spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {TABLE} (
    lineitem_id STRING, order_id STRING, user_id STRING, is_anonymous BOOLEAN,
    restaurant_id STRING, app_name STRING, order_ts_utc TIMESTAMP,
    business_date DATE, event_date DATE, order_hour_local INT, is_loyalty BOOLEAN,
    card_number_hash STRING, item_name STRING, item_name_raw STRING,
    category_raw STRING, category STRING, category_group STRING,
    item_quantity INT, item_price DECIMAL(10,2), deposit_amount DECIMAL(10,2),
    line_revenue DECIMAL(10,2), loaded_at TIMESTAMP, source_load_date DATE,
    record_hash STRING, is_deleted BOOLEAN, deleted_at DATE)
  USING iceberg
  PARTITIONED BY (months(business_date))
  TBLPROPERTIES ('format-version' = '2')""")

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {QUARANTINE} (
    source_table STRING, record_key STRING, run_date DATE,
    reject_reason STRING, raw_record STRING, quarantined_at TIMESTAMP)
  USING iceberg TBLPROPERTIES ('format-version' = '2')""")

def build():
    # ---------- Read one Bronze drawer ----------
    items = spark.read.parquet(f"{BRONZE}/order_items/load_date={LOAD_DATE}/")
    options = spark.read.parquet(f"{BRONZE}/order_item_options/load_date={LOAD_DATE}/")
    rows_read = items.count()

    # ---------- Remove test data (Idea 4: NULL-safe condition) ----------
    is_test = F.coalesce(
        (F.col("APP_NAME") == "Alltown Fresh - DEVELOPMENT") | (F.col("ITEM_CATEGORY") == "Test Items"),
        F.lit(False))
    test_rows = items.filter(is_test).count()
    items = items.filter(~is_test)

    # ---------- Deposit per line: aggregate options FIRST, then join (fan-out safe) ----------
    deposits = (options
        .filter(F.upper(F.trim("OPTION_NAME")) == "BOTTLE DEPOSIT")
        .groupBy("LINEITEM_ID")
        .agg(F.sum("OPTION_PRICE").cast(MONEY).alias("deposit_amount")))

    catmap = spark.table(CATMAP).alias("m")
    joined = (items.alias("i")
        .join(deposits.alias("d"), F.col("i.LINEITEM_ID") == F.col("d.LINEITEM_ID"), "left")
        .join(catmap, F.col("i.ITEM_CATEGORY") == F.col("m.category_raw"), "left"))

    # ---------- Shape the Silver row ----------
    local_ts = F.from_utc_timestamp(F.col("i.CREATION_TIME_UTC"), TZ)
    deposit = F.coalesce(F.col("d.deposit_amount"), F.lit(0).cast(MONEY))
    shaped = joined.select(
        F.col("i.LINEITEM_ID").alias("lineitem_id"),
        F.col("i.ORDER_ID").alias("order_id"),
        F.col("i.USER_ID").alias("user_id"),
        F.col("i.USER_ID").isNull().alias("is_anonymous"),
        F.col("i.RESTAURANT_ID").alias("restaurant_id"),
        F.col("i.APP_NAME").alias("app_name"),
        F.col("i.CREATION_TIME_UTC").alias("order_ts_utc"),
        F.to_date(local_ts).alias("business_date"),
        F.to_date(local_ts).alias("event_date"),
        F.hour(local_ts).alias("order_hour_local"),
        F.col("i.IS_LOYALTY").alias("is_loyalty"),
        hash_card(F.col("i.PRINTED_CARD_NUMBER")).alias("card_number_hash"),
        F.regexp_replace(F.trim(F.col("i.ITEM_NAME")), r"\*+$", "").alias("item_name"),
        F.col("i.ITEM_NAME").alias("item_name_raw"),
        F.col("i.ITEM_CATEGORY").alias("category_raw"),
        F.when(F.col("i.ITEM_CATEGORY").isNull(), F.lit("Uncategorized"))
         .otherwise(F.col("m.category")).alias("category"),
        F.when(F.col("i.ITEM_CATEGORY").isNull(), F.lit("Uncategorized"))
         .otherwise(F.col("m.category_group")).alias("category_group"),
        F.col("i.ITEM_QUANTITY").alias("item_quantity"),
        F.col("i.ITEM_PRICE").cast(MONEY).alias("item_price"),
        deposit.alias("deposit_amount"),
        (F.col("i.ITEM_PRICE") - deposit).cast(MONEY).alias("line_revenue"),
        F.col("i._extracted_at").alias("loaded_at"),
        F.lit(LOAD_DATE).alias("source_load_date"))

    # ---------- Quarantine ----------
    reason = (F.when(F.col("lineitem_id").isNull(), "null_lineitem_id")
               .when(F.col("order_ts_utc").isNull(), "null_timestamp")
               .when(F.col("item_price").isNull() | F.col("item_quantity").isNull(), "null_price_or_quantity")
               .when(F.col("item_quantity") <= 0, "non_positive_quantity")
               .when(F.col("category").isNull(), "unmapped_category"))
    checked = shaped.withColumn("reject_reason", reason).cache()
    rejected = checked.filter(F.col("reject_reason").isNotNull())
    good = checked.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    rejected_rows = rejected.count()
    spark.sql(f"DELETE FROM {QUARANTINE} "f"WHERE source_table = 'order_lines' AND run_date = DATE'{LOAD_DATE}'")
    if rejected_rows:
        (rejected.select(
            F.lit("order_lines").alias("source_table"),
            F.col("lineitem_id").alias("record_key"),
            F.lit(LOAD_DATE).alias("run_date"),
            "reject_reason",
            F.to_json(F.struct(*[c for c in rejected.columns if c != "reject_reason"])).alias("raw_record"),
            F.current_timestamp().alias("quarantined_at"))
         .writeTo(QUARANTINE).append())        # events -> append

    # ---------- Dedupe within the batch ----------
    newest_first = Window.partitionBy("lineitem_id").orderBy(F.col("loaded_at").desc())
    deduped = (good.withColumn("rn", F.row_number().over(newest_first))
                   .filter("rn = 1").drop("rn"))
    candidates = deduped.count()
    duplicates_removed = good.count() - candidates

    # ---------- Fingerprint + delete flags ----------
    business_cols = ["order_id", "user_id", "restaurant_id", "app_name", "order_ts_utc",
                     "is_loyalty", "card_number_hash", "item_name_raw", "category_raw",
                     "category", "category_group", "item_quantity", "item_price", "deposit_amount"]
    incoming = (deduped
        .withColumn("record_hash", F.sha2(F.concat_ws("||",
            *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in business_cols]), 256))
        .withColumn("is_deleted", F.lit(False))
        .withColumn("deleted_at", F.lit(None).cast("date")))

    # ---------- Keep only rows that are new or actually changed, then MERGE ----------
    existing = (spark.table(TABLE)
                .select("lineitem_id", F.col("record_hash").alias("existing_hash")))
    to_merge = (incoming.join(existing, "lineitem_id", "left")
                .filter(F.col("existing_hash").isNull() |
                        (F.col("existing_hash") != F.col("record_hash"))))
    new_rows = to_merge.filter(F.col("existing_hash").isNull()).count()
    changed_rows = to_merge.count() - new_rows
    unchanged_rows = candidates - new_rows - changed_rows
    print(f"[DIFF] new={new_rows} changed={changed_rows} unchanged={unchanged_rows}")

    if new_rows + changed_rows > 0:
        to_merge = to_merge.drop("existing_hash").localCheckpoint()
        to_merge.createOrReplaceTempView("incoming")
        spark.sql(f"""
          MERGE INTO {TABLE} t
          USING incoming s
          ON t.lineitem_id = s.lineitem_id
          WHEN MATCHED THEN UPDATE SET *
          WHEN NOT MATCHED THEN INSERT *""")
    else:
        print("[MERGE] skipped: nothing new or changed")

    # ---------- Every row accounted for ----------
    accounted = test_rows + rejected_rows + duplicates_removed + candidates
    print(f"[ORDER_LINES] load_date={LOAD_DATE} read={rows_read} test_excluded={test_rows} "
          f"quarantined={rejected_rows} duplicates_removed={duplicates_removed} "
          f"sent_to_merge={candidates} accounted={accounted}")
    if accounted != rows_read:
        raise ValueError(f"Row accounting mismatch: read={rows_read} accounted={accounted}")
    return {"read": rows_read, "written": candidates, "rejected": rejected_rows}

lc.audited(spark, run_id, args["JOB_NAME"], LOAD_DATE, "order_lines", build)

# ---------- What did MERGE actually change? (Iceberg snapshot summary) ----------
latest = spark.sql(f"SELECT operation, summary FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()[0]
s = latest["summary"]
print(f"[LATEST_SNAPSHOT] operation={latest['operation']} added={s.get('added-records')} "
      f"deleted={s.get('deleted-records')} total_rows_now={s.get('total-records')}")
job.commit()