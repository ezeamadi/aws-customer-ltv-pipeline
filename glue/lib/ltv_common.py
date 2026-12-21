"""
Shared helpers for every LTV pipeline Glue job.
"""

import json
import traceback
from datetime import datetime, timezone

import boto3
from pyspark import SparkConf
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.types import (StructType, StructField, StringType, DateType,
                               TimestampType, LongType)

CATALOG = "glue_catalog"
AUDIT_TABLE = f"{CATALOG}.ltv_ops.pipeline_audit"
SQLSERVER_DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"


# ---------- 1. Spark + Glue + Iceberg setup ----------
def create_context(args, warehouse="s3://ltv-silver-dea/"):
    """Start Spark already configured for UTC and for Iceberg tables in the Glue Data Catalog."""
    conf = SparkConf()
    conf.set("spark.sql.session.timeZone", "UTC")
    conf.set("spark.sql.extensions",
             "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    conf.set(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
    conf.set(f"spark.sql.catalog.{CATALOG}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    conf.set(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    conf.set(f"spark.sql.catalog.{CATALOG}.warehouse", warehouse)

    sc = SparkContext(conf=conf)
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    return sc, glue_context, spark, job


def get_run_id():
    """Glue passes --JOB_RUN_ID to every run (a reserved argument, so don't request it
    via getResolvedOptions). Read it straight from the command line instead."""
    import sys, uuid
    argv = sys.argv
    if "--JOB_RUN_ID" in argv:
        return argv[argv.index("--JOB_RUN_ID") + 1]
    return f"manual-{uuid.uuid4()}"   # fallback, e.g. when testing outside Glue


# ---------- Database helpers ----------
def get_db_credentials(secret_arn):
    secret = json.loads(
        boto3.client("secretsmanager").get_secret_value(SecretId=secret_arn)["SecretString"])
    return secret["username"], secret["password"]


def sqlserver_url(host, database):
    return (f"jdbc:sqlserver://{host}:1433;databaseName={database};"
            "encrypt=true;trustServerCertificate=true")


AUDIT_SCHEMA = StructType([
    StructField("run_id", StringType()),
    StructField("job_name", StringType()),
    StructField("run_date", DateType()),
    StructField("table_name", StringType()),
    StructField("status", StringType()),
    StructField("event_ts", TimestampType()),
    StructField("rows_read", LongType()),
    StructField("rows_written", LongType()),
    StructField("rows_rejected", LongType()),
    StructField("message", StringType()),
])


def ensure_audit_table(spark):
    """Create the audit table the first time; do nothing if it already exists."""
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
            run_id STRING, job_name STRING, run_date DATE, table_name STRING,
            status STRING, event_ts TIMESTAMP,
            rows_read BIGINT, rows_written BIGINT, rows_rejected BIGINT,
            message STRING)
        USING iceberg
        TBLPROPERTIES ('format-version' = '2')
    """)


def write_audit(spark, run_id, job_name, run_date, table_name, status,
                rows_read=None, rows_written=None, rows_rejected=None, message=None):
    """Append one line to the diary (never update existing lines)."""
    now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
    row = (run_id, job_name, run_date, table_name, status, now_utc,
           rows_read, rows_written, rows_rejected, (message or "")[:2000])
    spark.createDataFrame([row], AUDIT_SCHEMA).writeTo(AUDIT_TABLE).append()


def audited(spark, run_id, job_name, run_date, table_name, step):
    """Run step(): write STARTED, then SUCCEEDED with its counts, or FAILED with the error."""
    write_audit(spark, run_id, job_name, run_date, table_name, "STARTED")
    try:
        counts = step() or {}
    except Exception as exc:
        write_audit(spark, run_id, job_name, run_date, table_name, "FAILED",
                    message=f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}")
        raise   # still fail the job, so Glue and alerts see the failure
    write_audit(spark, run_id, job_name, run_date, table_name, "SUCCEEDED",
                rows_read=counts.get("read"), rows_written=counts.get("written"),
                rows_rejected=counts.get("rejected"))
    return counts

def resolve_args(argv, names):
    """Job parameters, overridden by Glue Workflow run properties when running inside a workflow.

    - Outside a workflow: identical to getResolvedOptions(argv, names).
    - Inside a workflow: any run property whose name is in `names` wins.
      The run property RUN_DATE also fills LOAD_DATE (Silver jobs' name for it).
    - RUN_DATE=auto is replaced by yesterday (UTC) and written back, so every
      later job in the same run sees the same fixed date.
    """
    import boto3
    from datetime import datetime, timedelta, timezone
    from awsglue.utils import getResolvedOptions

    args = getResolvedOptions(argv, names)
    if "--WORKFLOW_NAME" not in argv or "--WORKFLOW_RUN_ID" not in argv:
        return args

    wf = getResolvedOptions(argv, ["WORKFLOW_NAME", "WORKFLOW_RUN_ID"])
    glue = boto3.client("glue")
    props = glue.get_workflow_run_properties(
        Name=wf["WORKFLOW_NAME"], RunId=wf["WORKFLOW_RUN_ID"])["RunProperties"]

    if props.get("RUN_DATE") == "auto":
        props["RUN_DATE"] = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()
        glue.put_workflow_run_properties(
            Name=wf["WORKFLOW_NAME"], RunId=wf["WORKFLOW_RUN_ID"],
            RunProperties={"RUN_DATE": props["RUN_DATE"]})

    applied = {}
    for name in names:
        if name in props:
            args[name] = applied[name] = props[name]
        elif name == "LOAD_DATE" and "RUN_DATE" in props:
            args[name] = applied[name] = props["RUN_DATE"]
    print(f"[RUN_PROPERTIES] workflow={wf['WORKFLOW_NAME']} run={wf['WORKFLOW_RUN_ID']} applied={applied}")
    return args
