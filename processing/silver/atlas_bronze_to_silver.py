
import os
import sys
import json
from pathlib import Path
from datetime import datetime, timezone
from io import BytesIO

from dotenv import load_dotenv
from minio import Minio

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    when,
    lit,
    current_timestamp,
    from_unixtime,
    to_timestamp,
    coalesce
)

# =====================================================
# 1. PROJECT CONFIGURATION
# =====================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")

# Windows Hadoop configuration
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] = (
    r"C:\hadoop\bin;" + os.environ.get("PATH", "")
)

# Spark Python configuration
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Database-independent object storage configuration
S3_ENDPOINT = "localhost:9000"

BRONZE_BUCKET = "internet-nerve-bronze"
SILVER_BUCKET = "internet-nerve-silver"

# Bronze source prefix from successful ingestion
BRONZE_PREFIX = (
    "ripe_atlas/ingestion_date=20261214_195510/"
)

RUN_TIMESTAMP = datetime.now(timezone.utc).strftime(
    "%Y%m%d_%H%M%S"
)

SILVER_PREFIX = (
    f"ripe_atlas/processing_date={RUN_TIMESTAMP}/"
)

# =====================================================
# 2. INITIALIZE SILO CONNECTION
# =====================================================

print("\nInitializing Silo connection...")

MINIO_USER = os.getenv("MINIO_ROOT_USER")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")

if not MINIO_USER or not MINIO_PASSWORD:
    raise ValueError(
        "Silo credentials are missing in .env"
    )

s3_client = Minio(
    S3_ENDPOINT,
    access_key=MINIO_USER,
    secret_key=MINIO_PASSWORD,
    secure=False
)

if not s3_client.bucket_exists(BRONZE_BUCKET):
    raise RuntimeError("Bronze bucket not found.")

if not s3_client.bucket_exists(SILVER_BUCKET):
    raise RuntimeError("Silver bucket not found.")

print("Silo connection successful.")
print("Bronze bucket:", BRONZE_BUCKET)
print("Silver bucket:", SILVER_BUCKET)

# =====================================================
# 3. FIND AND DOWNLOAD BRONZE PARQUET FILES
# =====================================================

print("\nSearching Bronze bucket for Parquet files...")

bronze_objects = list(
    s3_client.list_objects(
        BRONZE_BUCKET,
        prefix=BRONZE_PREFIX,
        recursive=True
    )
)

parquet_objects = [
    obj for obj in bronze_objects
    if obj.object_name.endswith(".parquet")
]

if not parquet_objects:
    raise RuntimeError(
        "No Bronze Parquet files found in Silo."
    )

LOCAL_BRONZE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "silver_input"
    / RUN_TIMESTAMP
)

LOCAL_BRONZE.mkdir(
    parents=True,
    exist_ok=True
)

downloaded_files = []

print("\nDownloading Bronze Parquet files...")

for obj in parquet_objects:

    local_file = (
        LOCAL_BRONZE / Path(obj.object_name).name
    )

    s3_client.fget_object(
        BRONZE_BUCKET,
        obj.object_name,
        str(local_file)
    )

    downloaded_files.append(str(local_file))

    print("Downloaded:", obj.object_name)

print("\nTotal downloaded files:", len(downloaded_files))

# =====================================================
# 4. CREATE SPARK SESSION
# =====================================================

print("\nStarting Apache Spark...")

spark = (
    SparkSession.builder
    .appName("InternetNerve-Bronze-to-Silver")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    # =================================================
    # 5. READ BRONZE DATA
    # =================================================

    print("\nReading Bronze Parquet data...")

    bronze_df = spark.read.parquet(*downloaded_files)

    bronze_count = bronze_df.count()

    print("Bronze records:", f"{bronze_count:,}")

    if bronze_count == 0:
        raise RuntimeError("Bronze dataset is empty.")

    print("\nBRONZE SCHEMA:")
    bronze_df.printSchema()

    # =================================================
    # 6. DETECT MISSING IDENTITY KEYS
    # =================================================

    print("\nChecking missing identity keys...")

    missing_key_condition = (
        col("measurement_id").isNull()
        | col("probe_id").isNull()
        | col("timestamp").isNull()
    )

    missing_key_df = bronze_df.filter(
        missing_key_condition
    )

    keyed_df = bronze_df.filter(
        ~missing_key_condition
    )

    missing_key_count = missing_key_df.count()
    keyed_count = keyed_df.count()

    print("Records with missing keys:", f"{missing_key_count:,}")
    print("Records with valid keys:", f"{keyed_count:,}")

    # =================================================
    # 7. DETECT DUPLICATE RECORDS
    # =================================================

    print("\nDetecting duplicate records...")

    unique_columns = [
        "measurement_id",
        "probe_id",
        "timestamp"
    ]

    deduplicated_df = keyed_df.dropDuplicates(
        unique_columns
    )

    unique_count = deduplicated_df.count()

    duplicate_count = keyed_count - unique_count

    print("Unique records:", f"{unique_count:,}")
    print("Duplicate records:", f"{duplicate_count:,}")

    # =================================================
    # 8. VALIDATE PACKET COUNTERS
    # =================================================

    print("\nValidating packet counters...")

    invalid_packet_values = (
        (
            col("packets_sent").isNotNull()
            & (col("packets_sent") < 0)
        )
        |
        (
            col("packets_received").isNotNull()
            & (col("packets_received") < 0)
        )
        |
        (
            col("packets_sent").isNotNull()
            & col("packets_received").isNotNull()
            & (
                col("packets_received")
                > col("packets_sent")
            )
        )
    )

    # Unknown packet counters are not automatically invalid.
    invalid_packet_values = coalesce(
        invalid_packet_values,
        lit(False)
    )

    packet_rejected_df = (
        deduplicated_df
        .filter(invalid_packet_values)
        .withColumn(
            "rejection_reason",
            lit("Invalid packet counter values")
        )
    )

    valid_df = deduplicated_df.filter(
        ~invalid_packet_values
    )

    missing_key_rejected = (
        missing_key_df
        .withColumn(
            "rejection_reason",
            lit(
                "Missing measurement_id, probe_id or timestamp"
            )
        )
    )

    # Combine rejected records from both checks.
    rejected_df = packet_rejected_df.unionByName(
        missing_key_rejected,
        allowMissingColumns=True
    )

    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    print("Valid records:", f"{valid_count:,}")
    print("Rejected records:", f"{rejected_count:,}")

    # =================================================
    # 9. STANDARDIZE NETWORK MEASUREMENTS
    # =================================================

    print("\nStandardizing Silver data...")

    silver_df = (
        valid_df

        # Convert Unix timestamp into UTC timestamp.
        .withColumn(
            "measurement_time_utc",
            to_timestamp(
                from_unixtime(col("timestamp"))
            )
        )

        # Calculate packet loss percentage.
        .withColumn(
            "packet_loss_pct",
            when(
                (col("packets_sent") > 0)
                & col("packets_received").isNotNull()
                & col("packets_sent").isNotNull(),

                (
                    (
                        col("packets_sent")
                        - col("packets_received")
                    )
                    / col("packets_sent")
                ) * 100.0

            ).otherwise(None)
        )

        # Identify valid latency.
        .withColumn(
            "latency_valid",
            when(
                col("avg_rtt").isNotNull()
                & (col("avg_rtt") > 0),
                lit(True)
            ).otherwise(lit(False))
        )

        # Identify missing latency.
        .withColumn(
            "latency_missing",
            col("avg_rtt").isNull()
        )

        # Add Silver metadata.
        .withColumn(
            "silver_processed_at",
            current_timestamp()
        )

        .withColumn(
            "data_layer",
            lit("SILVER")
        )

        .withColumn(
            "data_source",
            lit("RIPE_ATLAS")
        )
    )

    # =================================================
    # 10. CALCULATE DATA QUALITY METRICS
    # =================================================

    print("\nCalculating data quality metrics...")

    missing_latency_count = silver_df.filter(
        col("avg_rtt").isNull()
    ).count()

    invalid_latency_count = silver_df.filter(
        col("avg_rtt").isNotNull()
        & (col("avg_rtt") <= 0)
    ).count()

    valid_latency_count = silver_df.filter(
        col("latency_valid") == True
    ).count()

    packet_loss_records = silver_df.filter(
        col("packet_loss_pct") > 0
    ).count()

    report = {
        "project": "INTERNET NERVE",
        "data_source": "RIPE Atlas",
        "processing_layer": "SILVER",

        "processing_timestamp_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "bronze_records": bronze_count,
        "records_with_valid_identity_keys": keyed_count,
        "records_with_missing_identity_keys": missing_key_count,
        "duplicate_records_detected": duplicate_count,
        "unique_records": unique_count,

        "valid_silver_records": valid_count,
        "rejected_records": rejected_count,

        "valid_latency_records": valid_latency_count,
        "missing_latency_records": missing_latency_count,
        "non_positive_latency_records": invalid_latency_count,
        "records_with_packet_loss": packet_loss_records,

        "bronze_bucket": BRONZE_BUCKET,
        "silver_bucket": SILVER_BUCKET
    }

    print("\nDATA QUALITY REPORT:")
    print(json.dumps(report, indent=4))

    # =================================================
    # 11. WRITE SILVER DATA LOCALLY
    # =================================================

    LOCAL_SILVER = (
        PROJECT_ROOT
        / "data"
        / "processed"
        / "silver"
        / RUN_TIMESTAMP
    )

    LOCAL_REJECTED = (
        PROJECT_ROOT
        / "data"
        / "processed"
        / "rejected"
        / RUN_TIMESTAMP
    )

    print("\nWriting clean Silver Parquet data...")

    silver_df.write \
        .mode("errorifexists") \
        .parquet(str(LOCAL_SILVER))

    print("Silver Parquet export successful.")

    print("\nWriting rejected records...")

    rejected_df.write \
        .mode("errorifexists") \
        .parquet(str(LOCAL_REJECTED))

    print("Rejected records export successful.")

    # =================================================
    # 12. VERIFY LOCAL PARQUET DATA
    # =================================================

    print("\nVerifying Silver Parquet records...")

    verified_silver = spark.read.parquet(
        str(LOCAL_SILVER)
    )

    verified_count = verified_silver.count()

    verified_rejected = spark.read.parquet(
        str(LOCAL_REJECTED)
    )

    verified_rejected_count = verified_rejected.count()

    print(
        "Expected Silver records:",
        f"{valid_count:,}"
    )

    print(
        "Verified Silver records:",
        f"{verified_count:,}"
    )

    print(
        "Expected rejected records:",
        f"{rejected_count:,}"
    )

    print(
        "Verified rejected records:",
        f"{verified_rejected_count:,}"
    )

    if verified_count != valid_count:
        raise RuntimeError(
            "Silver Parquet record count verification failed."
        )

    if verified_rejected_count != rejected_count:
        raise RuntimeError(
            "Rejected Parquet record count verification failed."
        )

    # =================================================
    # 13. UPLOAD SILVER DATA TO SILO
    # =================================================

    print("\nUploading Silver Parquet files to Silo...")

    uploaded_silver = []

    for file_path in LOCAL_SILVER.rglob("*.parquet"):

        object_name = (
            SILVER_PREFIX
            + "cleaned/"
            + file_path.relative_to(
                LOCAL_SILVER
            ).as_posix()
        )

        s3_client.fput_object(
            SILVER_BUCKET,
            object_name,
            str(file_path)
        )

        uploaded_silver.append(object_name)

        print("Uploaded:", object_name)

    if not uploaded_silver:
        raise RuntimeError(
            "No Silver Parquet files were uploaded."
        )

    # =================================================
    # 14. UPLOAD REJECTED RECORDS
    # =================================================

    print("\nUploading rejected records...")

    uploaded_rejected = []

    for file_path in LOCAL_REJECTED.rglob("*.parquet"):

        object_name = (
            SILVER_PREFIX
            + "rejected/"
            + file_path.relative_to(
                LOCAL_REJECTED
            ).as_posix()
        )

        s3_client.fput_object(
            SILVER_BUCKET,
            object_name,
            str(file_path)
        )

        uploaded_rejected.append(object_name)

        print("Uploaded:", object_name)

    if rejected_count > 0 and not uploaded_rejected:
        raise RuntimeError(
            "Rejected Parquet files were not uploaded."
        )

    # =================================================
    # 15. UPLOAD DATA QUALITY REPORT
    # =================================================

    report_bytes = json.dumps(
        report,
        indent=4
    ).encode("utf-8")

    report_object = (
        SILVER_PREFIX
        + "data_quality_report.json"
    )

    s3_client.put_object(
        SILVER_BUCKET,
        report_object,
        BytesIO(report_bytes),
        length=len(report_bytes),
        content_type="application/json"
    )

    print("\nData quality report uploaded.")

    # =================================================
    # 16. VERIFY SILVER OBJECT STORAGE
    # =================================================

    print("\nVerifying Silver bucket uploads...")

    stored_objects = list(
        s3_client.list_objects(
            SILVER_BUCKET,
            prefix=SILVER_PREFIX,
            recursive=True
        )
    )

    stored_silver = [
        obj for obj in stored_objects
        if "/cleaned/" in obj.object_name
        and obj.object_name.endswith(".parquet")
    ]

    stored_rejected = [
        obj for obj in stored_objects
        if "/rejected/" in obj.object_name
        and obj.object_name.endswith(".parquet")
    ]

    report_exists = any(
        obj.object_name == report_object
        for obj in stored_objects
    )

    if len(stored_silver) != len(uploaded_silver):
        raise RuntimeError(
            "Silver upload verification failed."
        )

    if len(stored_rejected) != len(uploaded_rejected):
        raise RuntimeError(
            "Rejected data upload verification failed."
        )

    if not report_exists:
        raise RuntimeError(
            "Data quality report upload verification failed."
        )

    # =================================================
    # 17. FINAL SILVER REPORT
    # =================================================

    print("\n" + "=" * 60)
    print("INTERNET NERVE - SILVER PROCESSING REPORT")
    print("=" * 60)

    print("Bronze records:", f"{bronze_count:,}")
    print("Duplicates detected:", f"{duplicate_count:,}")
    print("Silver records:", f"{verified_count:,}")
    print("Rejected records:", f"{verified_rejected_count:,}")

    print(
        "Silver Parquet files uploaded:",
        len(stored_silver)
    )

    print(
        "Rejected Parquet files uploaded:",
        len(stored_rejected)
    )

    print("Quality report uploaded:", report_exists)

    print("Silver bucket:", SILVER_BUCKET)
    print("Silver object prefix:", SILVER_PREFIX)

    print("\nSILVER RECORD VERIFICATION: PASSED")
    print("SILO UPLOAD VERIFICATION: PASSED")

    print("\nSILVER PROCESSING COMPLETED SUCCESSFULLY")

finally:

    spark.stop()

    print("\nSpark session stopped.")
