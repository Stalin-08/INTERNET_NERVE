
import os
import sys
from pathlib import Path
from datetime import datetime, timezone

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
from minio import Minio

# =====================================================
# 1. PROJECT CONFIGURATION
# =====================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")

JDBC_JAR = PROJECT_ROOT / "drivers" / "postgresql-42.7.15.jar"

DB_USER = os.getenv("POSTGRES_USER")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD")

DB_URL = "jdbc:postgresql://localhost:5433/internet_nerve"

S3_ENDPOINT = "localhost:9000"
BUCKET_NAME = "internet-nerve-bronze"

# Silo provides an S3-compatible API.
# We use the MinIO Python SDK to upload files to Silo.

s3_client = Minio(
    S3_ENDPOINT,
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False
)

# =====================================================
# 2. VALIDATE CONFIGURATION
# =====================================================

print("\nValidating project configuration...")

if not JDBC_JAR.exists():
    raise FileNotFoundError(
        f"PostgreSQL JDBC driver not found: {JDBC_JAR}"
    )

if not DB_USER or not DB_PASSWORD:
    raise ValueError(
        "PostgreSQL credentials are missing in .env"
    )

if not os.getenv("MINIO_ROOT_USER"):
    raise ValueError(
        "Silo username is missing in .env"
    )

if not os.getenv("MINIO_ROOT_PASSWORD"):
    raise ValueError(
        "Silo password is missing in .env"
    )

if not s3_client.bucket_exists(BUCKET_NAME):
    raise RuntimeError(
        f"Bronze bucket does not exist: {BUCKET_NAME}"
    )

print("Configuration validation successful.")
print("JDBC driver:", JDBC_JAR.name)
print("Silo bucket:", BUCKET_NAME)

# =====================================================
# 3. CONFIGURE PYTHON FOR SPARK
# =====================================================

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# =====================================================
# 4. CREATE SPARK SESSION
# =====================================================

print("\nStarting Apache Spark...")

spark = (
    SparkSession.builder
    .appName("InternetNerve-Atlas-Bronze-Ingestion")
    .master("local[*]")
    .config("spark.driver.extraClassPath", str(JDBC_JAR))
    .config("spark.executor.extraClassPath", str(JDBC_JAR))
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:

    # =================================================
    # 5. READ POSTGRESQL DATA USING SPARK JDBC
    # =================================================

    print("\nConnecting Spark to PostgreSQL...")

    connection_properties = {
        "user": DB_USER,
        "password": DB_PASSWORD,
        "driver": "org.postgresql.Driver",
        "fetchsize": "10000"
    }

    query = """
    (
        SELECT
            id,
            measurement_id,
            probe_id,
            timestamp,
            destination_name,
            destination_ip,
            source_ip,
            source_address,
            protocol,
            address_family,
            ttl,
            packet_size,
            packets_sent,
            packets_received,
            duplicate_packets,
            min_rtt,
            max_rtt,
            avg_rtt,
            result_details::text AS result_details,
            measurement_type,
            measurement_name,
            measurement_interval,
            stored_timestamp,
            ingested_at
        FROM atlas_ping_results
    ) AS atlas_source
    """

    df = (
        spark.read
        .jdbc(
            url=DB_URL,
            table=query,
            properties=connection_properties
        )
    )

    # =================================================
    # 6. DISPLAY DATAFRAME INFORMATION
    # =================================================

    print("\nSPARK DATAFRAME SCHEMA:")
    df.printSchema()

    print("\nCounting PostgreSQL records...")

    total_records = df.count()

    print(f"\nTotal PostgreSQL records read: {total_records:,}")

    if total_records == 0:
        raise RuntimeError(
            "No records were found in PostgreSQL."
        )

    # =================================================
    # 7. ADD BRONZE METADATA
    # =================================================

    print("\nAdding Bronze metadata...")

    bronze_df = (
        df
        .withColumn(
            "bronze_ingested_at",
            current_timestamp()
        )
        .withColumn(
            "data_source",
            lit("RIPE_ATLAS")
        )
        .withColumn(
            "source_table",
            lit("atlas_ping_results")
        )
    )

    # =================================================
    # 8. CREATE LOCAL PARQUET OUTPUT DIRECTORY
    # =================================================

    run_timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%d_%H%M%S"
    )

    local_output = (
        PROJECT_ROOT
        / "data"
        / "processed"
        / "bronze"
        / run_timestamp
    )

    s3_prefix = (
        f"ripe_atlas/ingestion_date={run_timestamp}/"
    )

    print("\nBronze output configuration:")
    print("Local output:", local_output)
    print("Silo bucket:", BUCKET_NAME)
    print("Silo prefix:", s3_prefix)

    # =================================================
    # 9. WRITE BRONZE DATA AS PARQUET
    # =================================================

    print("\nWriting Bronze data to Parquet...")

    bronze_df.write \
        .mode("errorifexists") \
        .parquet(str(local_output))

    print("\nLocal Parquet export completed.")

    # =================================================
    # 10. VERIFY LOCAL PARQUET RECORD COUNT
    # =================================================

    print("\nVerifying local Bronze Parquet data...")

    parquet_df = spark.read.parquet(str(local_output))

    parquet_count = parquet_df.count()

    print(f"PostgreSQL records: {total_records:,}")
    print(f"Parquet records:    {parquet_count:,}")

    if parquet_count != total_records:
        raise RuntimeError(
            "Bronze Parquet record count does not match PostgreSQL!"
        )

    print("Local Parquet verification successful.")

    # =================================================
    # 11. UPLOAD PARQUET FILES TO SILO
    # =================================================

    print("\nUploading Parquet files to Silo...")

    uploaded_objects = []

    parquet_files = list(
        local_output.rglob("*.parquet")
    )

    if not parquet_files:
        raise RuntimeError(
            "No Parquet data files were generated."
        )

    for file_path in parquet_files:

        object_name = (
            s3_prefix
            + file_path.relative_to(local_output).as_posix()
        )

        s3_client.fput_object(
            BUCKET_NAME,
            object_name,
            str(file_path)
        )

        uploaded_objects.append(object_name)

        print("Uploaded:", object_name)

    print(
        f"\nTotal Parquet files uploaded: {len(uploaded_objects)}"
    )

    # =================================================
    # 12. VERIFY OBJECT STORAGE UPLOAD
    # =================================================

    print("\nVerifying Bronze bucket...")

    stored_objects = list(
        s3_client.list_objects(
            BUCKET_NAME,
            prefix=s3_prefix,
            recursive=True
        )
    )

    parquet_objects = [
        obj for obj in stored_objects
        if obj.object_name.endswith(".parquet")
    ]

    if not parquet_objects:
        raise RuntimeError(
            "No Parquet files were found in the Bronze bucket."
        )

    if len(parquet_objects) != len(uploaded_objects):
        raise RuntimeError(
            "Uploaded object count does not match "
            "verified Parquet object count."
        )

    # =================================================
    # 13. FINAL BRONZE INGESTION REPORT
    # =================================================

    print("\n" + "=" * 60)
    print("INTERNET NERVE - BRONZE INGESTION REPORT")
    print("=" * 60)

    print(f"PostgreSQL records read: {total_records:,}")
    print(f"Parquet records verified: {parquet_count:,}")
    print(f"Parquet files uploaded: {len(uploaded_objects)}")
    print(f"Parquet files verified: {len(parquet_objects)}")

    print(f"Bronze bucket: {BUCKET_NAME}")
    print(f"Silo endpoint: {S3_ENDPOINT}")
    print(f"Silo object prefix: {s3_prefix}")

    print("\nLOCAL PARQUET VERIFICATION: PASSED")
    print("SILO UPLOAD VERIFICATION: PASSED")

    print("\nBRONZE INGESTION COMPLETED SUCCESSFULLY")

finally:

    spark.stop()

    print("\nSpark session stopped.")

