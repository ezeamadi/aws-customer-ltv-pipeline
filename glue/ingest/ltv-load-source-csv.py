"""
One-time setup: create the ltv_source database and tables in RDS SQL Server and load the source CSVs.
Reads:  landing CSVs in the Bronze bucket (landing/initial/)
Writes: SQL Server dbo.order_items, dbo.order_item_options, dbo.date_dim (typed, cast-checked, recounted)
"""

import sys, json
import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType

args = getResolvedOptions(sys.argv, ["JOB_NAME", "DB_HOST", "DB_SECRET_ARN", "LANDING_PATH"])

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"

# ---------- Credentials from Secrets Manager ----------
secret = json.loads(
    boto3.client("secretsmanager").get_secret_value(SecretId=args["DB_SECRET_ARN"])["SecretString"]
)
DB_USER, DB_PASSWORD = secret["username"], secret["password"]

def jdbc_url(database):
    return (f"jdbc:sqlserver://{args['DB_HOST']}:1433;databaseName={database};"
            "encrypt=true;trustServerCertificate=true")

def run_sql(database, statements):
    """Run DDL/maintenance SQL through plain JDBC (Spark's JDBC writer can't run DDL)."""
    jvm = sc._gateway.jvm
    jvm.java.lang.Class.forName(DRIVER)
    conn = jvm.java.sql.DriverManager.getConnection(jdbc_url(database), DB_USER, DB_PASSWORD)
    try:
        stmt = conn.createStatement()
        for sql in statements:
            stmt.execute(sql)
    finally:
        conn.close()

# ---------- Database, tables, indexes ----------
run_sql("master", ["IF DB_ID('ltv_source') IS NULL CREATE DATABASE ltv_source;"])

run_sql("ltv_source", [
    """IF OBJECT_ID('dbo.order_items') IS NULL CREATE TABLE dbo.order_items (
         APP_NAME            NVARCHAR(100) NULL,
         RESTAURANT_ID       VARCHAR(24)   NULL,
         CREATION_TIME_UTC   DATETIME2(3)  NULL,
         ORDER_ID            VARCHAR(24)   NULL,
         USER_ID             VARCHAR(24)   NULL,
         PRINTED_CARD_NUMBER VARCHAR(32)   NULL,
         IS_LOYALTY          BIT           NULL,
         CURRENCY            CHAR(3)       NULL,
         LINEITEM_ID         VARCHAR(24)   NULL,
         ITEM_CATEGORY       NVARCHAR(400) NULL,
         ITEM_NAME           NVARCHAR(255) NULL,
         ITEM_PRICE          DECIMAL(10,2) NULL,
         ITEM_QUANTITY       INT           NULL);""",
    """IF OBJECT_ID('dbo.order_item_options') IS NULL CREATE TABLE dbo.order_item_options (
         ORDER_ID          VARCHAR(24)   NULL,
         LINEITEM_ID       VARCHAR(24)   NULL,
         OPTION_GROUP_NAME NVARCHAR(255) NULL,
         OPTION_NAME       NVARCHAR(255) NULL,
         OPTION_PRICE      DECIMAL(10,2) NULL,
         OPTION_QUANTITY   INT           NULL);""",
    """IF OBJECT_ID('dbo.date_dim') IS NULL CREATE TABLE dbo.date_dim (
         date_key     VARCHAR(10)   NULL,
         [year]       INT           NULL,
         [month]      INT           NULL,
         [week]       INT           NULL,
         day_of_week  VARCHAR(10)   NULL,
         is_weekend   BIT           NULL,
         is_holiday   BIT           NULL,
         holiday_name NVARCHAR(100) NULL);""",
    """IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_order_items_creation_time')
         CREATE INDEX ix_order_items_creation_time ON dbo.order_items (CREATION_TIME_UTC);""",
    """IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_options_lineitem')
         CREATE INDEX ix_options_lineitem ON dbo.order_item_options (LINEITEM_ID);""",
    # Idempotency: empty the tables so a re-run produces the same result, not duplicates
    "TRUNCATE TABLE dbo.order_items;",
    "TRUNCATE TABLE dbo.order_item_options;",
    "TRUNCATE TABLE dbo.date_dim;",
])

# ---------- Read CSVs as strings ----------
def read_csv(name):
    return (spark.read
            .option("header", True)
            .option("quote", '"')
            .option("escape", '"')
            .option("multiLine", True)
            .csv(f"{args['LANDING_PATH']}/{name}.csv"))

def assert_casts_ok(raw_df, typed_df, columns, table):
    """Spark turns failed casts into NULL silently. Fail loudly instead."""
    for c in columns:
        before = raw_df.filter(F.col(c).isNotNull()).count()
        after = typed_df.filter(F.col(c).isNotNull()).count()
        if before != after:
            raise ValueError(f"{table}.{c}: {before - after} values failed to cast")

# ---------- Cast to proper types ----------
raw_items = read_csv("order_items")
items = raw_items.select(
    "APP_NAME", "RESTAURANT_ID",
    F.to_timestamp("CREATION_TIME_UTC").alias("CREATION_TIME_UTC"),
    "ORDER_ID", "USER_ID", "PRINTED_CARD_NUMBER",
    F.col("IS_LOYALTY").cast("boolean").alias("IS_LOYALTY"),
    "CURRENCY", "LINEITEM_ID", "ITEM_CATEGORY", "ITEM_NAME",
    F.col("ITEM_PRICE").cast(DecimalType(10, 2)).alias("ITEM_PRICE"),
    F.col("ITEM_QUANTITY").cast(IntegerType()).alias("ITEM_QUANTITY"),
)
assert_casts_ok(raw_items, items,
                ["CREATION_TIME_UTC", "IS_LOYALTY", "ITEM_PRICE", "ITEM_QUANTITY"], "order_items")

raw_options = read_csv("order_item_options")
options = raw_options.select(
    "ORDER_ID", "LINEITEM_ID", "OPTION_GROUP_NAME", "OPTION_NAME",
    F.col("OPTION_PRICE").cast(DecimalType(10, 2)).alias("OPTION_PRICE"),
    F.col("OPTION_QUANTITY").cast(IntegerType()).alias("OPTION_QUANTITY"),
)
assert_casts_ok(raw_options, options, ["OPTION_PRICE", "OPTION_QUANTITY"], "order_item_options")

raw_dates = read_csv("date_dim")
dates = raw_dates.select(
    "date_key",
    F.col("year").cast(IntegerType()).alias("year"),
    F.col("month").cast(IntegerType()).alias("month"),
    F.col("week").cast(IntegerType()).alias("week"),
    "day_of_week",
    F.col("is_weekend").cast("boolean").alias("is_weekend"),
    F.col("is_holiday").cast("boolean").alias("is_holiday"),
    "holiday_name",
)
assert_casts_ok(raw_dates, dates, ["year", "month", "week", "is_weekend", "is_holiday"], "date_dim")

# ---------- Write, then prove the counts match ----------
def write_table(df, table):
    (df.write.format("jdbc")
       .option("url", jdbc_url("ltv_source"))
       .option("dbtable", f"dbo.{table}")
       .option("user", DB_USER)
       .option("password", DB_PASSWORD)
       .option("driver", DRIVER)
       .option("batchsize", 5000)
       .mode("append")
       .save())

def db_count(table):
    return (spark.read.format("jdbc")
              .option("url", jdbc_url("ltv_source"))
              .option("query", f"SELECT COUNT(*) AS n FROM dbo.{table}")
              .option("user", DB_USER)
              .option("password", DB_PASSWORD)
              .option("driver", DRIVER)
              .load().collect()[0]["n"])

for df, table in [(items, "order_items"), (options, "order_item_options"), (dates, "date_dim")]:
    file_rows = df.count()
    write_table(df, table)
    loaded_rows = db_count(table)
    print(f"[LOAD] {table}: file={file_rows} database={loaded_rows}")
    if file_rows != loaded_rows:
        raise ValueError(f"{table}: count mismatch file={file_rows} database={loaded_rows}")

job.commit()
