import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload
from datetime import datetime
from zoneinfo import zoneInfo

import boto3
import io


## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# =====================================================
# CONFIG TEST 11/27
# =====================================================

# Google Drive Folder
FOLDER_ID = "1nWLTiL7lHESNg-b5mJq8APSgtUT1KBAy"

# Target file
TARGET_FILE = "PBJ_Daily_Nurse_Staffing_Q2_2024.csv"

# Local Glue temp file
LOCAL_FILE = f"/tmp/{TARGET_FILE}"

# Google credential stored in S3
SECRETS_BUCKET = "nage-hospital-project"
SECRETS_KEY = "config/google-cred.json"

SERVICE_ACCOUNT_FILE = "/tmp/google-cred.json"

# Bronze Landing Location
BRONZE_BUCKET = "nage-hospital-project"


# =====================================================
# DOWNLOAD GOOGLE CREDENTIAL JSON
# =====================================================

s3 = boto3.client("s3")

s3.download_file(
    SECRETS_BUCKET,
    SECRETS_KEY,
    SERVICE_ACCOUNT_FILE
)

print("Google credentials downloaded")

# =====================================================
# GOOGLE DRIVE AUTHENTICATION
# =====================================================

creds = service_account.Credentials.from_service_account_file(
    SERVICE_ACCOUNT_FILE,
    scopes=["https://www.googleapis.com/auth/drive.readonly"]
)

drive_service = build(
    "drive",
    "v3",
    credentials=creds
)

print("Connected to Google Drive")

# =====================================================
# FIND FILE IN GOOGLE DRIVE FOLDER
# =====================================================

results = drive_service.files().list(
    q=f"'{FOLDER_ID}' in parents and trashed=false",
    fields="files(id,name)"
).execute()

files = results.get("files", [])

# target_file = None

for file in files:

    file_name = file["name"]

    if not file_name.lower().endswith(".csv"):
        continue

    print(f"Found & Processing: {file_name}")

    local_file = f"/tmp/{file_name}"

    request = drive_service.files().get_media(
        fileId=file["id"]
    )
    print(f"Downloading {file_name}")


# =====================================================
# DOWNLOAD FILE FROM GOOGLE DRIVE
# =====================================================

    with io.FileIO(LOCAL_FILE, "wb") as fh:

        downloader = MediaIoBaseDownload(
            fh,
            request
        )

        done = False

        while not done:
            status, done = downloader.next_chunk()

# print("Download Complete")

# =====================================================
# COPY RAW FILE TO BRONZE S3
# =====================================================

    # Ingested_type
    load_ts = datetime.now(
        zoneInfo("America/Los_Angeles")
        ).strptime("%Y-%m-%d_%H-%M-%S")

    BRONZE_KEY = (
        "raw/PBJ_Daily_Nurse_Staffing/"
        f"ingested_ts{load_ts}/"
        f"{file_name}"
    )

    s3.upload_file(
        LOCAL_FILE,
        BRONZE_BUCKET,
        BRONZE_KEY
    )

    print(
        f"Uploaded to s3://{BRONZE_BUCKET}/{BRONZE_KEY}"
    )

# =====================================================
# ANALYZE USING SPARK
# =====================================================

s3_path = f"s3://{BRONZE_BUCKET}/{BRONZE_KEY}"

df = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(s3_path)
)

print(f"Rows    : {df.count()}")
print(f"Columns : {len(df.columns)}")

df.printSchema()

df.show(10, truncate=False)


job.commit()
