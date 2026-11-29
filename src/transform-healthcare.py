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

# sc = SparkContext()
glueContext = GlueContext(spark.sparkContext)
# spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# =====================================================
# CONFIG Test
# =====================================================

TABLE_NAME = "glue_catalog.healthcare_silver.pbj_daily_staffing"

BUCKET = "nage-hospital-project"

CONTROL_KEY = "control/last_processed.txt"

RAW_PREFIX = "raw/PBJ_Daily_Nurse_Staffing/"

# Spark Table exist
table_exists = True

try:
    spark.table(TABLE_NAME)
    print("Table exists")
except:
    table_exists = False
    print("Table does not exist")

# =====================================================
# INITIAL LOAD
# =====================================================

if not table_exists:

    raw_path = (
        "s3://nage-hospital-project/raw/"
        "PBJ_Daily_Nurse_Staffing/*/*.csv"
    )

    # Read CSV
    df_raw = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(raw_path)
    )

    # Check data
    print("Row Count:", df_raw.count())

    # Create database
    spark.sql("""
    CREATE DATABASE IF NOT EXISTS glue_catalog.healthcare_silver
    LOCATION 's3://nage-hospital-project/silver/healthcare_silver.db/'
    """)

# Write Iceberg table
    (
        df_raw.writeTo(
            "glue_catalog.healthcare_silver.pbj_state_avg"
        )
        .using("iceberg")
        .tableProperty("location", "s3://nage-hospital-project/silver/healthcare_silver.db/pbj_state_avg")
        .createOrReplace()
    )

    print("Iceberg table created")


## INCREMENTAL LOGIC
else:
# BUCKET = "nage-hospital-project"
# CONTROL_KEY = "control/last_processed.txt"
# RAW_PREFIX = "raw/PBJ_Daily_Nurse_Staffing/"

## Creating S3 session 
    s3 = boto3.client("s3")

    # -----------------------------------------------
    # Read Watermark
    # -----------------------------------------------

    obj = s3.get_object(
        Bucket=BUCKET,
        Key=CONTROL_KEY
    )

    last_processed_ts = (
        obj["Body"]
        .read()
        .decode("utf-8")
        .strip()
    )

    print(f"Watermark : {last_processed_ts}")

# -------------------------------------------------
    # Get Available Bronze Folders
# -------------------------------------------------

    folders = []

    response = s3.list_objects_v2(
        Bucket=BUCKET,
        Prefix=RAW_PREFIX,
        Delimiter="/"
    )

    for prefix in response.get("CommonPrefixes", []):

        folder = (
            prefix["Prefix"]
            .split("/")[-2]
        )

        folder_ts = folder.replace(
            "ingested_ts=",
            ""
        )

        if folder_ts > last_processed_ts:
            folders.append(
                f"s3://{BUCKET}/{prefix['Prefix']}*.csv"
            )

print("New Folders")

for f in folders:
    print(f)

# -------------------------------------------------
# Exit if No New Files
# -------------------------------------------------
    if len(folders) == 0:
    
        print("No new files found")
    
    else:
    
        # ---------------------------------------------
        # Read New Files Only
        # ---------------------------------------------
    
        df_new = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(folders)
        )
    
        # -------------------------------------------
        # Stage Data
        # -------------------------------------------
    
        df_new.createOrReplaceTempView(
            "stg_pbj"
        )
    
        # ---------------------------------------------
        # SCD1 Merge
        # ---------------------------------------------
    
        spark.sql("""
        MERGE INTO
        glue_catalog.hospital_silver.pbj_daily_staffing t
    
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
    
        # ---------------------------------------------
        # Update Watermark
        # ---------------------------------------------
    
        newest_folder = max(
            [
                x.split("ingested_ts=")[1]
                 .split("/")[0]
                for x in folders
            ]
        )
    
        s3.put_object(
            Bucket=BUCKET,
            Key=CONTROL_KEY,
            Body=newest_folder
        )
    
        print(
            f"Updated Watermark : {newest_folder}"
        )
    
    
job.commit()
