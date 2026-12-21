"""
Load the version-controlled category mapping and validate it (no duplicates, no blanks,
every raw category in Bronze covered).
Reads:  reference/ref_category_map.csv, Bronze order_items
Writes: ltv_silver.ref_category_map (replaced)
"""

import sys
from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F
import ltv_common as lc

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BRONZE_BUCKET", "MAP_PATH"])
sc, glue_context, spark, job = lc.create_context(args)
run_id = lc.get_run_id()
lc.ensure_audit_table(spark)
TABLE = f"{lc.CATALOG}.ltv_silver.ref_category_map"

# ---------- Read your CSV ----------
mapping = (spark.read.option("header", True).option("quote", '"').option("escape", '"')
           .csv(args["MAP_PATH"])
           .select("category_raw",
                   F.trim("category").alias("category"),
                   F.trim("category_group").alias("category_group"))
           .filter(F.col("category_raw").isNotNull() & (F.col("category_raw") != "")))

# ---------- Validate the list itself ----------
duplicates = mapping.groupBy("category_raw").count().filter("count > 1")
blanks = mapping.filter((F.coalesce("category", F.lit("")) == "") |
                        (F.coalesce("category_group", F.lit("")) == ""))
if duplicates.count() or blanks.count():
    duplicates.show(truncate=False); blanks.show(truncate=False)
    raise ValueError("Mapping has duplicate raw values or blank clean values; see above")

# ---------- Every category in Bronze today must be in the list ----------
bronze_categories = (spark.read.parquet(f"s3://{args['BRONZE_BUCKET']}/order_items/")
                     .select(F.col("ITEM_CATEGORY").alias("category_raw"))
                     .filter(F.col("category_raw").isNotNull()).distinct())
unmapped = bronze_categories.join(mapping, "category_raw", "left_anti")
if unmapped.count():
    unmapped.show(truncate=False)
    raise ValueError("Some Bronze categories are missing from the mapping; see above")

# ---------- Load (reference data: derived from your file, so replace it) ----------
def build():
    mapping.writeTo(TABLE).using("iceberg").tableProperty("format-version", "2").createOrReplace()
    n = spark.table(TABLE).count()
    return {"read": n, "written": n, "rejected": 0}

lc.audited(spark, run_id, args["JOB_NAME"], None, "ref_category_map", build)
spark.table(TABLE).groupBy("category_group").count().orderBy("category_group").show(truncate=False)
job.commit()