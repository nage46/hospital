import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
import boto3
from pyspark.sql.functions import *
from pyspark.sql import SparkSession

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

spark = (SparkSession.builder
    .appName("Iceberg-Glue-Integration")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    .config("spark.sql.catalog.glue_catalog.warehouse", "s3://nage-hospital-project/silver/")
    .config("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .getOrCreate()
)

glueContext = GlueContext(spark.sparkContext)
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# =====================================================
# CONFIG
# =====================================================
DATABASE_NAME = "healthcare_silver"
TABLE_SHORT_NAME = "pbj_daily_staffing"
TABLE_NAME = f"glue_catalog.{DATABASE_NAME}.{TABLE_SHORT_NAME}"
BUCKET = "nage-hospital-project"
CONTROL_KEY = "control/last_processed.txt"
RAW_PREFIX = "raw/PBJ_Daily_Nurse_Staffing/"

# Check if target Iceberg table exists
table_exists = True
try:
    spark.table(TABLE_NAME)
    print(f"Table exists: {TABLE_NAME}")
except Exception:
    table_exists = False
    print(f"Table does not exist: {TABLE_NAME}")

# =====================================================
# INITIAL LOAD
# =====================================================
if not table_exists:
    raw_path = f"s3://{BUCKET}/{RAW_PREFIX}*/*.csv"

    df_raw = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(raw_path)
    )

    print("Row Count:", df_raw.count())

    spark.sql(f"""
        CREATE DATABASE IF NOT EXISTS glue_catalog.{DATABASE_NAME}
        LOCATION 's3://{BUCKET}/silver/{DATABASE_NAME}.db/'
    """)

    (
        df_raw.writeTo(TABLE_NAME)
        .using("iceberg")
        .tableProperty("location", f"s3://{BUCKET}/silver/{DATABASE_NAME}.db/{TABLE_SHORT_NAME}")
        .createOrReplace()
    )

    print(f"Iceberg table created: {TABLE_NAME}")

# =====================================================
# INCREMENTAL LOAD
# =====================================================
else:
    s3 = boto3.client("s3")

    # Read Watermark
    obj = s3.get_object(Bucket=BUCKET, Key=CONTROL_KEY)
    last_processed_ts = obj["Body"].read().decode("utf-8").strip()
    print(f"Watermark : {last_processed_ts}")

    # Get Available Bronze Folders
    folders = []
    response = s3.list_objects_v2(
        Bucket=BUCKET,
        Prefix=RAW_PREFIX,
        Delimiter="/"
    )

    for prefix in response.get("CommonPrefixes", []):
        folder = prefix["Prefix"].split("/")[-2]
        folder_ts = folder.replace("ingested_ts=", "")

        if folder_ts > last_processed_ts:
            folders.append(f"s3://{BUCKET}/{prefix['Prefix']}*.csv")

    print("New Folders")
    for f in folders:
        print(f)

    # Exit if No New Files
    if len(folders) == 0:
        print("No new files found")
    else:
        df_new = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(folders)
        )

        df_new.createOrReplaceTempView("stg_pbj")

        # SCD1 Merge
        spark.sql(f"""
            MERGE INTO {TABLE_NAME} t
            USING stg_pbj s
            ON
                t.PROVNUM = s.PROVNUM
            AND
                t.WorkDate = s.WorkDate
            WHEN MATCHED THEN
                UPDATE SET *
            WHEN NOT MATCHED THEN
                INSERT *
        """)

        print("Merge Complete")

        # Update Watermark
        newest_folder = max(
            [
                x.split("ingested_ts=")[1].split("/")[0]
                for x in folders
            ]
        )

        s3.put_object(
            Bucket=BUCKET,
            Key=CONTROL_KEY,
            Body=newest_folder
        )

        print(f"Updated Watermark : {newest_folder}")

job.commit()
