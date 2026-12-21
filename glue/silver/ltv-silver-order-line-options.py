"""
Clean option rows, attach each option to its parent line's business date,
deduplicate exact copies, then diff-then-MERGE.
Reads:  Bronze order_item_options (one load_date), ltv_silver.order_lines
Writes: ltv_silver.order_line_options, ltv_silver.quarantine
"""

import sys
from datetime import date
from pyspark.sql import functions as F, Window
from pyspark.sql.types import DecimalType
import ltv_common as lc

args = lc.resolve_args(sys.argv, ["JOB_NAME", "LOAD_DATE", "BRONZE_BUCKET"])

sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)

LOAD_DATE = date.fromisoformat(args["LOAD_DATE"])
TABLE = f"{lc.CATALOG}.ltv_silver.order_line_options"
LINES = f"{lc.CATALOG}.ltv_silver.order_lines"
QUARANTINE = f"{lc.CATALOG}.ltv_silver.quarantine"
MONEY = DecimalType(10, 2)
KEY = ["lineitem_id", "option_group_name", "option_name"]

spark.sql(f"""
  CREATE TABLE IF NOT EXISTS {TABLE} (
    lineitem_id STRING, order_id STRING, option_group_name STRING, option_name STRING,
    option_name_raw STRING, option_price DECIMAL(10,2), option_quantity INT, is_deposit BOOLEAN,
    business_date DATE, event_date DATE, loaded_at TIMESTAMP, source_load_date DATE,
    record_hash STRING, is_deleted BOOLEAN, deleted_at DATE)
  USING iceberg PARTITIONED BY (months(business_date))
  TBLPROPERTIES ('format-version' = '2')""")

def clean_name(col):
    """Trim and collapse repeated spaces: 'Add Aged  Provolone' -> 'Add Aged Provolone'."""
    return F.regexp_replace(F.trim(col), r"\s+", " ")

def build():
    # ---------- Read one Bronze drawer and shape it ----------
    raw = spark.read.parquet(f"s3://{args['BRONZE_BUCKET']}/order_item_options/load_date={LOAD_DATE}/")
    rows_read = raw.count()
    shaped = raw.select(
        F.col("LINEITEM_ID").alias("lineitem_id"),
        F.col("ORDER_ID").alias("order_id"),
        clean_name(F.col("OPTION_GROUP_NAME")).alias("option_group_name"),
        clean_name(F.col("OPTION_NAME")).alias("option_name"),
        F.col("OPTION_NAME").alias("option_name_raw"),
        F.col("OPTION_PRICE").cast(MONEY).alias("option_price"),
        F.col("OPTION_QUANTITY").alias("option_quantity"),
        (F.upper(clean_name(F.col("OPTION_NAME"))) == "BOTTLE DEPOSIT").alias("is_deposit"),
        F.col("_extracted_at").alias("loaded_at"),
        F.lit(LOAD_DATE).alias("source_load_date")
    )

    # ---------- Quarantine invalid rows (delete-then-write = rerun-safe) ----------
    reason = (F.when(F.col("lineitem_id").isNull(), "null_lineitem_id")
               .when(F.col("option_name").isNull(), "null_option_name")
               .when(F.col("option_price").isNull(), "null_option_price"))
    checked = shaped.withColumn("reject_reason", reason).cache()
    rejected = checked.filter(F.col("reject_reason").isNotNull())
    valid = checked.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    rejected_rows = rejected.count()
    spark.sql(f"DELETE FROM {QUARANTINE} WHERE source_table = 'order_line_options' "
              f"AND run_date = DATE'{LOAD_DATE}'")
    if rejected_rows:
        (rejected.select(F.lit("order_line_options").alias("source_table"),
                         F.concat_ws("|", *KEY).alias("record_key"),
                         F.lit(LOAD_DATE).alias("run_date"), "reject_reason",
                         F.to_json(F.struct(*[c for c in rejected.columns if c != "reject_reason"])).alias("raw_record"),
                         F.current_timestamp().alias("quarantined_at"))
         .writeTo(QUARANTINE).append())

    # ---------- Keep only options whose parent line is in Silver ----------
    parents = spark.table(LINES).filter(~F.col("is_deleted")).select("lineitem_id", "business_date")
    with_parent = valid.join(parents, "lineitem_id", "inner").withColumn("event_date", F.col("business_date"))
    no_parent = valid.count() - with_parent.count()

    # ---------- Dedupe on the composite key ----------
    newest_first = Window.partitionBy(*KEY).orderBy(F.col("loaded_at").desc())
    deduped = (with_parent.withColumn("rn", F.row_number().over(newest_first))
                          .filter("rn = 1").drop("rn"))
    candidates = deduped.count()
    duplicates_removed = with_parent.count() - candidates
    removed_value = (with_parent.agg(F.sum("option_price")).collect()[0][0] - deduped.agg(F.sum("option_price")).collect()[0][0])
    print(f"[DEDUPE] option value removed by deduplication = {removed_value}")

    # ---------- Fingerprint, diff, MERGE ----------
    business_cols = ["order_id", "option_name_raw", "option_price", "option_quantity"]
    incoming = (deduped
        .withColumn("record_hash", F.sha2(F.concat_ws("||",
            *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in business_cols]), 256))
        .withColumn("is_deleted", F.lit(False))
        .withColumn("deleted_at", F.lit(None).cast("date")))

    existing = spark.table(TABLE).select(*KEY, F.col("record_hash").alias("existing_hash"))
    to_merge = (incoming.join(existing, KEY, "left")
                .filter(F.col("existing_hash").isNull() | (F.col("existing_hash") != F.col("record_hash"))))
    new_rows = to_merge.filter(F.col("existing_hash").isNull()).count()
    changed_rows = to_merge.count() - new_rows
    print(f"[DIFF] new={new_rows} changed={changed_rows} unchanged={candidates - new_rows - changed_rows}")

    if new_rows + changed_rows > 0:
        to_merge.drop("existing_hash").localCheckpoint().createOrReplaceTempView("incoming")
        spark.sql(f"""
          MERGE INTO {TABLE} t USING incoming s
          ON t.lineitem_id = s.lineitem_id
             AND t.option_group_name = s.option_group_name
             AND t.option_name = s.option_name
          WHEN MATCHED THEN UPDATE SET *
          WHEN NOT MATCHED THEN INSERT *""")
    else:
        print("[MERGE] skipped: nothing new or changed")

    # ---------- Every row accounted for ----------
    accounted = rejected_rows + no_parent + duplicates_removed + candidates
    print(f"[OPTIONS] load_date={LOAD_DATE} read={rows_read} quarantined={rejected_rows} "
          f"no_silver_parent={no_parent} duplicates_removed={duplicates_removed} "
          f"candidates={candidates} accounted={accounted}")
    if accounted != rows_read:
        raise ValueError(f"Row accounting mismatch: read={rows_read} accounted={accounted}")
    return {"read": rows_read, "written": new_rows + changed_rows, "rejected": rejected_rows}

lc.audited(spark, run_id, args["JOB_NAME"], LOAD_DATE, "order_line_options", build)
job.commit()