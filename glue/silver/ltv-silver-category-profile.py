"""
Profiling helper: list every raw item category with counts, examples and a suggested clean name,
used to build the version-controlled category mapping.
Reads:  Bronze order_items
Writes: CSV of category candidates to the artifacts bucket (temp/)
"""

import sys
from awsglue.utils import getResolvedOptions
from pyspark.sql import functions as F
import ltv_common as lc

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BRONZE_BUCKET", "ARTIFACTS_BUCKET"])
sc, glue_context, spark, job = lc.create_context(args)

items = spark.read.parquet(f"s3://{args['BRONZE_BUCKET']}/order_items/")
URL_PATTERN = r"https?://\S*?#"          # "https://" ... up to the first "#"

profile = (items
    .groupBy(F.col("ITEM_CATEGORY").alias("category_raw"))
    .agg(F.count("*").alias("row_count"),
         F.concat_ws(" | ", F.slice(F.collect_set("ITEM_NAME"), 1, 3)).alias("example_items"))
    .withColumn("suggested_category", F.trim(F.regexp_replace("category_raw", URL_PATTERN, "")))
    .select("category_raw", "suggested_category", "row_count", "example_items")
    .orderBy(F.desc("row_count")))

profile.show(100, truncate=False)
(profile.coalesce(1)
        .write.mode("overwrite").option("header", True)
        .csv(f"s3://{args['ARTIFACTS_BUCKET']}/temp/category_candidates/"))
job.commit()
