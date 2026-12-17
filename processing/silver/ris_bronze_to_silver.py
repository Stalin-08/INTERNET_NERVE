"""
INTERNET-NERVE
RIPE RIS Bronze-to-Silver processing

Fixes the timestamp/address-family JSON shape:
- Reads JSONL as text (does NOT infer the dynamic JSON objects as giant STRUCTs).
- Parses event_timestamp and address_family as MAP fields.
- Extracts the single timestamp key and address-family value safely.
- Validates, deduplicates, writes Parquet, uploads to Silo, and writes a quality report.

Run from the project root:
    python processing/silver/ris_bronze_to_silver.py
"""

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv
from minio import Minio

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    when,
    current_timestamp,
    from_unixtime,
    to_timestamp,
    from_json,
    map_keys,
    map_values,
    size,
    split,
    trim,
    upper,
    coalesce,
    length,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    IntegerType,
    ArrayType,
    MapType,
)


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

BRONZE_BUCKET = "internet-nerve-bronze"
SILVER_BUCKET = "internet-nerve-silver"

# Override this in .env if a new Bronze ingestion folder is created.
BRONZE_OBJECT = os.getenv(
    "RIS_BRONZE_OBJECT",
    "ripe_ris/ingestion_date=20261214_202624/"
    "extracted_events/bgp_events.jsonl",
)

RUN_TIMESTAMP = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
SILVER_PREFIX = f"ripe_ris/processing_date={RUN_TIMESTAMP}/"

BRONZE_LOCAL_DIR = PROJECT_ROOT / "data" / "processed" / "ris_bronze_input"
INPUT_FILE = BRONZE_LOCAL_DIR / "bgp_events.jsonl"

OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "ris_silver_output"
CLEAN_DIR = OUTPUT_DIR / "cleaned"
REJECTED_DIR = OUTPUT_DIR / "rejected"


# ============================================================
# 2. S3-COMPATIBLE STORAGE CONNECTION (SILO)
# ============================================================

s3_client = Minio(
    "localhost:9000",
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False,
)


# ============================================================
# 3. EXPLICIT JSON SCHEMA
# ============================================================
# Important:
# event_timestamp in the source is a JSON object such as:
#     {"1797279000": "2026-12-14T20:10:00"}
# address_family is a JSON object such as:
#     {"1": "IPv4"}
#
# Spark's normal schema inference converts those objects into STRUCTs.
# Reading the line as text and applying from_json with MAP types avoids
# that problem and keeps the schema stable between ingestion batches.

BGP_SCHEMA = StructType([
    StructField(
        "event_timestamp",
        MapType(StringType(), StringType(), valueContainsNull=True),
        True,
    ),
    StructField(
        "address_family",
        MapType(StringType(), StringType(), valueContainsNull=True),
        True,
    ),
    StructField("event_type", StringType(), True),
    StructField("prefix", StringType(), True),
    StructField("prefix_length", IntegerType(), True),
    StructField("peer_as", StringType(), True),
    StructField("local_as", StringType(), True),
    StructField("peer_ip", StringType(), True),
    StructField("local_ip", StringType(), True),
    StructField("mrt_subtype", StringType(), True),
    StructField("as_path", ArrayType(StringType()), True),
    StructField("as_path_length", IntegerType(), True),
    StructField("origin_as", StringType(), True),
    StructField("origin", StringType(), True),
    StructField("next_hop", StringType(), True),
    StructField("communities", ArrayType(StringType()), True),
    StructField("mrt_message_number", LongType(), True),
    StructField("data_source", StringType(), True),
    StructField("collector", StringType(), True),
])


# ============================================================
# 4. DOWNLOAD BRONZE EVENTS
# ============================================================

def download_bronze_events():
    print("\nSTEP 1: DOWNLOADING RIPE RIS BRONZE DATA")

    BRONZE_LOCAL_DIR.mkdir(parents=True, exist_ok=True)

    if INPUT_FILE.exists():
        INPUT_FILE.unlink()

    s3_client.fget_object(
        BRONZE_BUCKET,
        BRONZE_OBJECT,
        str(INPUT_FILE),
    )

    file_size = INPUT_FILE.stat().st_size
    print("Downloaded:", INPUT_FILE)
    print("Size MB:", round(file_size / (1024 * 1024), 2))

    if file_size <= 0:
        raise RuntimeError("Downloaded Bronze JSONL file is empty.")

    print("Bronze download successful.")


# ============================================================
# 5. CREATE SPARK SESSION
# ============================================================

def create_spark_session():
    print("\nSTEP 2: STARTING SPARK")

    spark = (
        SparkSession.builder
        .appName("InternetNerve-RIS-Bronze-to-Silver")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.debug.maxToStringFields", "100")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    print("Spark version:", spark.version)
    return spark


# ============================================================
# 6. READ AND NORMALIZE BRONZE JSONL
# ============================================================

def read_bronze_data(spark):
    print("\nSTEP 3: READING JSONL AS TEXT AND PARSING WITH FIXED SCHEMA")

    # Read each JSONL record as a plain string. Do not use spark.read.json()
    # here, because dynamic timestamp keys are inferred as STRUCT fields.
    raw_df = spark.read.text(str(INPUT_FILE)).withColumnRenamed("value", "raw_json")

    parsed_df = raw_df.withColumn(
        "event",
        from_json(
            col("raw_json"),
            BGP_SCHEMA,
            {"mode": "PERMISSIVE"},
        ),
    )

    df = parsed_df.select(
        col("raw_json"),
        col("event.*"),
    )

    # The timestamp JSON object should contain one key: the Unix timestamp.
    # map_keys/map_values are valid here because the explicit schema declares
    # these columns as MAP (not STRUCT).
    timestamp_key = when(
        size(col("event_timestamp")) > 0,
        map_keys(col("event_timestamp")).getItem(0),
    )

    family_key = when(
        size(col("address_family")) > 0,
        map_keys(col("address_family")).getItem(0),
    )

    family_value = when(
        size(col("address_family")) > 0,
        map_values(col("address_family")).getItem(0),
    )

    normalized = (
        df
        .withColumn(
            "event_timestamp_raw",
            timestamp_key,
        )
        .withColumn(
            "event_timestamp",
            col("event_timestamp_raw").cast("long"),
        )
        .withColumn(
            "address_family_raw",
            coalesce(family_value, family_key),
        )
        .withColumn(
            "address_family",
            when(
                upper(trim(col("address_family_raw"))).isin("1", "IPV4", "AFI_IPV4"),
                lit("IPv4"),
            )
            .when(
                upper(trim(col("address_family_raw"))).isin("2", "IPV6", "AFI_IPV6"),
                lit("IPv6"),
            )
            .otherwise(col("address_family_raw")),
        )
        .withColumn("event_type", upper(trim(col("event_type"))))
        .withColumn("prefix", trim(col("prefix")))
        .withColumn(
            "prefix_length",
            coalesce(
                col("prefix_length"),
                split(col("prefix"), "/").getItem(1).cast("int"),
            ),
        )
        .withColumn(
            "as_path_length",
            coalesce(
                col("as_path_length"),
                when(col("as_path").isNotNull(), size(col("as_path"))).otherwise(lit(0)),
            ),
        )
    )

    total_records = normalized.count()
    print("Bronze event records:", total_records)

    if total_records == 0:
        raise RuntimeError("No BGP events found in the Bronze JSONL file.")

    print("\nNORMALIZED SCHEMA:")
    normalized.printSchema()

    print("\nNORMALIZED SAMPLE:")
    normalized.select(
        "event_timestamp",
        "event_type",
        "prefix",
        "prefix_length",
        "address_family",
        "peer_as",
        "peer_ip",
    ).show(5, truncate=False)

    # Count parse failures separately so malformed JSON is not silently lost.
    parse_failures = normalized.filter(
        col("event_timestamp").isNull()
        & col("event_type").isNull()
        & col("prefix").isNull()
    ).count()

    print("Rows with no parsed event fields:", parse_failures)
    return normalized


# ============================================================
# 7. VALIDATE BGP EVENTS
# ============================================================

def validate_bgp_events(df):
    print("\nSTEP 4: VALIDATING BGP EVENTS")

    missing_required = (
        col("event_timestamp").isNull()
        | col("event_type").isNull()
        | col("prefix").isNull()
        | (length(trim(col("prefix"))) == 0)
        | col("prefix_length").isNull()
        | col("peer_as").isNull()
        | col("peer_ip").isNull()
    )

    invalid_event_type = ~col("event_type").isin(
        "ANNOUNCEMENT",
        "WITHDRAWAL",
    )

    invalid_timestamp = (
        col("event_timestamp").isNull()
        | (col("event_timestamp") <= 0)
    )

    invalid_family = ~col("address_family").isin("IPv4", "IPv6")

    invalid_prefix_length = (
        (col("prefix_length") < 0)
        | (
            (col("address_family") == "IPv4")
            & (col("prefix_length") > 32)
        )
        | (
            (col("address_family") == "IPv6")
            & (col("prefix_length") > 128)
        )
    )

    invalid_as_path_length = (
        col("as_path_length").isNotNull()
        & (col("as_path_length") < 0)
    )

    df = df.withColumn(
        "rejection_reason",
        when(col("event_timestamp").isNull() & col("raw_json").isNotNull(),
             "INVALID_TIMESTAMP_JSON_SHAPE_OR_VALUE")
        .when(missing_required, "MISSING_REQUIRED_FIELD")
        .when(invalid_event_type, "INVALID_EVENT_TYPE")
        .when(invalid_family, "INVALID_ADDRESS_FAMILY")
        .when(invalid_prefix_length, "INVALID_PREFIX_LENGTH")
        .when(invalid_timestamp, "INVALID_TIMESTAMP")
        .when(invalid_as_path_length, "INVALID_AS_PATH_LENGTH")
        .otherwise(lit(None).cast("string")),
    )

    rejected_df = df.filter(col("rejection_reason").isNotNull())
    valid_df = df.filter(col("rejection_reason").isNull())

    rejected_count = rejected_df.count()
    valid_count = valid_df.count()

    print("Valid events:", valid_count)
    print("Rejected events:", rejected_count)

    if valid_count == 0:
        print("\nREJECTION REASONS:")
        rejected_df.groupBy("rejection_reason").count().show(truncate=False)
        raise RuntimeError(
            "Zero valid RIS events. No Silver data was published. "
            "Inspect the sample and rejection reasons above."
        )

    print("\nREJECTION REASONS:")
    rejected_df.groupBy("rejection_reason").count().show(truncate=False)

    return valid_df, rejected_df, valid_count, rejected_count


# ============================================================
# 8. REMOVE DUPLICATE EVENTS
# ============================================================

def remove_duplicates(df):
    print("\nSTEP 5: REMOVING DUPLICATE EVENTS")

    before_count = df.count()

    identity_columns = [
        "collector",
        "event_timestamp",
        "event_type",
        "prefix",
        "prefix_length",
        "peer_as",
        "peer_ip",
        "mrt_message_number",
    ]

    clean_df = df.dropDuplicates(identity_columns)
    after_count = clean_df.count()
    duplicate_count = before_count - after_count

    print("Events before deduplication:", before_count)
    print("Events after deduplication:", after_count)
    print("Duplicate events:", duplicate_count)

    return clean_df, duplicate_count


# ============================================================
# 9. ADD SILVER ANALYTICAL COLUMNS
# ============================================================

def transform_silver_data(df):
    print("\nSTEP 6: ADDING SILVER COLUMNS")

    return (
        df
        .withColumn(
            "event_time_utc",
            to_timestamp(from_unixtime(col("event_timestamp"))),
        )
        .withColumn("event_date", col("event_time_utc").cast("date"))
        .withColumn(
            "event_hour",
            to_timestamp(from_unixtime((col("event_timestamp") / 3600).cast("long") * 3600)),
        )
        .withColumn(
            "as_path_length",
            coalesce(col("as_path_length"), lit(0)),
        )
        .withColumn(
            "is_announcement",
            col("event_type") == "ANNOUNCEMENT",
        )
        .withColumn(
            "is_withdrawal",
            col("event_type") == "WITHDRAWAL",
        )
        .withColumn("silver_processed_at", current_timestamp())
        .withColumn("data_layer", lit("SILVER"))
    )


# ============================================================
# 10. SAVE SILVER PARQUET FILES
# ============================================================

def save_silver_data(clean_df, rejected_df):
    print("\nSTEP 7: SAVING SILVER PARQUET")

    if clean_df.limit(1).count() == 0:
        raise RuntimeError("Clean Silver DataFrame is empty; refusing to publish.")

    if OUTPUT_DIR.exists():
        shutil.rmtree(OUTPUT_DIR)

    CLEAN_DIR.mkdir(parents=True, exist_ok=True)
    REJECTED_DIR.mkdir(parents=True, exist_ok=True)

    clean_df.write.mode("overwrite").parquet(str(CLEAN_DIR))
    rejected_df.write.mode("overwrite").parquet(str(REJECTED_DIR))

    print("Cleaned Parquet saved:", CLEAN_DIR)
    print("Rejected Parquet saved:", REJECTED_DIR)

    return CLEAN_DIR, REJECTED_DIR


# ============================================================
# 11. UPLOAD SILVER DATA TO SILO
# ============================================================

def upload_directory(local_directory, object_prefix):
    uploaded_count = 0

    parquet_files = sorted(local_directory.rglob("*.parquet"))

    for file_path in parquet_files:
        relative_path = file_path.relative_to(local_directory)
        object_name = object_prefix + relative_path.as_posix()

        s3_client.fput_object(
            SILVER_BUCKET,
            object_name,
            str(file_path),
            content_type="application/octet-stream",
        )

        uploaded_count += 1
        print("Uploaded:", object_name)

    return uploaded_count


# ============================================================
# 12. CREATE AND UPLOAD QUALITY REPORT
# ============================================================

def create_quality_report(
    bronze_count,
    valid_count,
    rejected_count,
    duplicate_count,
    clean_count,
    uploaded_files,
):
    reconciliation_passed = (
        bronze_count == rejected_count + duplicate_count + clean_count
    )

    report = {
        "project": "INTERNET-NERVE",
        "source": "RIPE RIS",
        "collector": "rrc00",
        "processing_layer": "SILVER",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "bronze_object": BRONZE_OBJECT,
        "silver_prefix": SILVER_PREFIX,
        "bronze_input_records": bronze_count,
        "valid_events_before_deduplication": valid_count,
        "rejected_events": rejected_count,
        "duplicate_events": duplicate_count,
        "clean_silver_events": clean_count,
        "uploaded_parquet_files": uploaded_files,
        "event_types": ["ANNOUNCEMENT", "WITHDRAWAL"],
        "normalization": {
            "event_timestamp": "Unix timestamp extracted from event_timestamp MAP key",
            "address_family": "IPv4/IPv6 normalized from address_family MAP value or key",
            "prefix_length": "Uses source value or derives from prefix",
            "as_path_length": "Uses source value or derives from AS path array",
        },
        "validation_rules": [
            "Required event fields must not be null",
            "Event type must be ANNOUNCEMENT or WITHDRAWAL",
            "Address family must be IPv4 or IPv6",
            "IPv4 prefix length must be between 0 and 32",
            "IPv6 prefix length must be between 0 and 128",
            "Event timestamp must be positive",
            "AS path length must not be negative",
        ],
        "record_reconciliation": {
            "bronze_records": bronze_count,
            "valid_before_deduplication": valid_count,
            "rejected_records": rejected_count,
            "duplicate_records": duplicate_count,
            "clean_silver_records": clean_count,
            "reconciliation_passed": reconciliation_passed,
        },
    }

    report_path = OUTPUT_DIR / "ris_silver_quality_report.json"
    with open(report_path, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4)

    object_name = SILVER_PREFIX + "metadata/ris_silver_quality_report.json"

    s3_client.fput_object(
        SILVER_BUCKET,
        object_name,
        str(report_path),
        content_type="application/json",
    )

    print("Silver quality report uploaded:", object_name)
    return reconciliation_passed


# ============================================================
# 13. MAIN PIPELINE
# ============================================================

def main():
    print("=" * 70)
    print("INTERNET-NERVE: RIPE RIS BRONZE TO SILVER")
    print("=" * 70)

    spark = None

    try:
        download_bronze_events()
        spark = create_spark_session()

        bronze_df = read_bronze_data(spark)
        bronze_count = bronze_df.count()

        valid_df, rejected_df, valid_count, rejected_count = (
            validate_bgp_events(bronze_df)
        )

        clean_df, duplicate_count = remove_duplicates(valid_df)
        clean_df = transform_silver_data(clean_df)
        clean_count = clean_df.count()

        if clean_count == 0:
            raise RuntimeError("Clean Silver event count is zero; refusing to upload.")

        clean_path, rejected_path = save_silver_data(clean_df, rejected_df)

        print("\nSTEP 8: UPLOADING SILVER DATA")

        clean_uploaded = upload_directory(
            clean_path,
            SILVER_PREFIX + "cleaned/",
        )
        rejected_uploaded = upload_directory(
            rejected_path,
            SILVER_PREFIX + "rejected/",
        )

        uploaded_files = clean_uploaded + rejected_uploaded

        if clean_uploaded == 0:
            raise RuntimeError("No clean Parquet files were uploaded.")

        reconciliation_passed = create_quality_report(
            bronze_count,
            valid_count,
            rejected_count,
            duplicate_count,
            clean_count,
            uploaded_files,
        )

        print("\n" + "=" * 70)
        print("RIPE RIS SILVER PROCESSING COMPLETED")
        print("=" * 70)
        print("Bronze input:", bronze_count)
        print("Valid events:", valid_count)
        print("Rejected events:", rejected_count)
        print("Duplicate events:", duplicate_count)
        print("Clean Silver events:", clean_count)
        print("Uploaded Parquet files:", uploaded_files)
        print("Silver bucket:", SILVER_BUCKET)
        print("Silver prefix:", SILVER_PREFIX)

        if not reconciliation_passed:
            raise RuntimeError(
                "RECORD RECONCILIATION FAILED. Check the Silver quality report."
            )

        print("\nRECORD RECONCILIATION: PASSED")
        print("SILVER PROCESSING: SUCCESS")

    except Exception as error:
        print("\nRIPE RIS SILVER PROCESSING FAILED")
        print("ERROR:", str(error))
        raise

    finally:
        if spark is not None:
            spark.stop()
            print("\nSpark stopped")


if __name__ == "__main__":
    main()
