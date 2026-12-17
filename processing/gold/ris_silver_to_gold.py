
import os
import json
import shutil
from pathlib import Path
from datetime import datetime, timezone

from dotenv import load_dotenv
from minio import Minio

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    count,
    countDistinct,
    sum as spark_sum,
    avg,
    max as spark_max,
    min as spark_min,
    when,
    round as spark_round,
    current_timestamp
)


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")

SILVER_BUCKET = "internet-nerve-silver"
GOLD_BUCKET = "internet-nerve-gold"

def get_latest_silver_prefix():

    prefixes = set()

    for obj in s3_client.list_objects(
        SILVER_BUCKET,
        prefix="ripe_ris/",
        recursive=True
    ):
        if not obj.object_name.endswith(".parquet"):
            continue

        parts = obj.object_name.split("/")

        if (
            len(parts) >= 4
            and parts[1].startswith("processing_date=")
            and parts[2] == "cleaned"
        ):
            prefixes.add("/".join(parts[:3]) + "/")

    if not prefixes:
        raise RuntimeError("No RIS Silver cleaned Parquet runs found")

    return max(prefixes)



RUN_TIMESTAMP = datetime.now(
    timezone.utc
).strftime("%Y%m%d_%H%M%S")

GOLD_PREFIX = (
    f"ripe_ris/run_date={RUN_TIMESTAMP}/"
)

LOCAL_INPUT_DIR = (
    PROJECT_ROOT / "data" / "processed" / "ris_gold_input"
)

LOCAL_OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "processed" / "ris_gold_output"
)

LOCAL_SILVER_DIR = LOCAL_INPUT_DIR / "cleaned"

LOCAL_GOLD_DIR = LOCAL_OUTPUT_DIR / "datasets"

QUALITY_REPORT_PATH = (
    LOCAL_OUTPUT_DIR / "ris_gold_quality_report.json"
)


# ============================================================
# 2. SILO STORAGE CONNECTION
# ============================================================

s3_client = Minio(
    "localhost:9000",
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False
)


SILVER_PREFIX = get_latest_silver_prefix()


# ============================================================
# 3. DOWNLOAD SILVER PARQUET FILES
# ============================================================

def download_silver_data():

    print("\nSTEP 1: DOWNLOADING SILVER DATA")

    # IMPORTANT:
    # Remove files from previous runs. Otherwise Spark may read both
    # old and newly downloaded Parquet files from this local directory.
    if LOCAL_SILVER_DIR.exists():
        print("Removing previous local Silver download:", LOCAL_SILVER_DIR)
        shutil.rmtree(LOCAL_SILVER_DIR)

    LOCAL_SILVER_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    print("Selected Silver prefix:", SILVER_PREFIX)

    downloaded_files = 0
    downloaded_bytes = 0

    objects = s3_client.list_objects(
        SILVER_BUCKET,
        prefix=SILVER_PREFIX,
        recursive=True
    )

    for obj in objects:

        if not obj.object_name.endswith(".parquet"):
            continue

        filename = Path(obj.object_name).name
        local_path = LOCAL_SILVER_DIR / filename

        s3_client.fget_object(
            SILVER_BUCKET,
            obj.object_name,
            str(local_path)
        )

        downloaded_files += 1
        downloaded_bytes += local_path.stat().st_size

        print("Downloaded:", filename)

    if downloaded_files == 0:
        raise RuntimeError(
            f"No Silver Parquet files found under: {SILVER_PREFIX}"
        )

    print("\nTotal Silver Parquet files downloaded:", downloaded_files)
    print("Total downloaded size (bytes):", downloaded_bytes)
    print("Local Silver folder is clean and contains only this run's files.")


# ============================================================
# 4. CREATE SPARK SESSION
# ============================================================

def create_spark_session():

    print("\nSTEP 2: STARTING SPARK")

    spark = (
        SparkSession.builder
        .appName("InternetNerve-RIS-Silver-to-Gold")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Spark version:", spark.version)

    return spark


# ============================================================
# 5. READ SILVER DATA
# ============================================================

def read_silver_data(spark):

    print("\nSTEP 3: READING SILVER PARQUET DATA")

    df = spark.read.parquet(
        str(LOCAL_SILVER_DIR)
    )

    total_records = df.count()

    print("Silver records:", total_records)

    if total_records == 0:
        raise RuntimeError(
            "Silver dataset is empty"
        )

    print("\nSILVER SCHEMA:")

    df.printSchema()

    print("\nSAMPLE SILVER RECORDS:")

    df.select(
        "event_timestamp",
        "event_time_utc",
        "event_type",
        "prefix",
        "prefix_length",
        "peer_as",
        "origin_as",
        "as_path_length",
        "collector"
    ).show(5, truncate=False)

    required_columns = [
        "event_timestamp",
        "event_type",
        "event_time_utc",
        "event_date",
        "event_hour",
        "prefix",
        "prefix_length",
        "peer_as",
        "origin_as",
        "as_path_length",
        "address_family",
        "collector"
    ]

    missing_columns = [
        name for name in required_columns
        if name not in df.columns
    ]

    if missing_columns:
        raise RuntimeError(
            f"Missing Silver columns: {missing_columns}"
        )

    return df


# ============================================================
# 6. PREPARE GOLD INPUT
# ============================================================

def prepare_gold_input(df):

    print("\nSTEP 4: PREPARING GOLD INPUT")

    df = (
        df

        .withColumn(
            "is_announcement",
            when(
                col("event_type") == "ANNOUNCEMENT",
                1
            ).otherwise(0)
        )

        .withColumn(
            "is_withdrawal",
            when(
                col("event_type") == "WITHDRAWAL",
                1
            ).otherwise(0)
        )

        .withColumn(
            "gold_processed_at",
            current_timestamp()
        )
    )

    return df


# ============================================================
# 7. GOLD DATASET 1: HOURLY BGP INTELLIGENCE
# ============================================================

def create_bgp_hourly_intelligence(df):

    print(
        "\nSTEP 5: CREATING BGP HOURLY INTELLIGENCE"
    )

    result = (
        df

        .groupBy(
            "event_hour",
            "collector",
            "address_family"
        )

        .agg(

            count("*").alias(
                "total_bgp_events"
            ),

            spark_sum(
                "is_announcement"
            ).alias(
                "announcement_count"
            ),

            spark_sum(
                "is_withdrawal"
            ).alias(
                "withdrawal_count"
            ),

            countDistinct(
                "prefix"
            ).alias(
                "unique_prefixes"
            ),

            countDistinct(
                "peer_as"
            ).alias(
                "unique_peer_as"
            ),

            avg(
                "as_path_length"
            ).alias(
                "average_as_path_length"
            ),

            spark_max(
                "as_path_length"
            ).alias(
                "maximum_as_path_length"
            )
        )

        .withColumn(
            "withdrawal_percentage",

            spark_round(
                when(
                    col("total_bgp_events") > 0,
                    col("withdrawal_count") /
                    col("total_bgp_events") * 100
                ).otherwise(0),
                2
            )
        )

        .withColumn(
            "gold_dataset",
            lit("bgp_hourly_intelligence")
        )

        .withColumn(
            "gold_processed_at",
            current_timestamp()
        )
    )

    print(
        "Hourly intelligence records:",
        result.count()
    )

    result.orderBy(
        col("event_hour").desc()
    ).show(10, truncate=False)

    return result


# ============================================================
# 8. GOLD DATASET 2: PREFIX INSTABILITY
# ============================================================

def create_prefix_instability(df):

    print(
        "\nSTEP 6: CREATING PREFIX INSTABILITY"
    )

    result = (
        df

        .groupBy(
            "prefix",
            "prefix_length",
            "address_family"
        )

        .agg(

            count("*").alias(
                "total_routing_events"
            ),

            spark_sum(
                "is_announcement"
            ).alias(
                "announcement_count"
            ),

            spark_sum(
                "is_withdrawal"
            ).alias(
                "withdrawal_count"
            ),

            countDistinct(
                "peer_as"
            ).alias(
                "unique_peer_as"
            ),

            countDistinct(
                "collector"
            ).alias(
                "collector_count"
            ),

            spark_min(
                "event_time_utc"
            ).alias(
                "first_observed"
            ),

            spark_max(
                "event_time_utc"
            ).alias(
                "last_observed"
            )
        )

        .withColumn(
            "withdrawal_percentage",

            spark_round(
                when(
                    col("total_routing_events") > 0,
                    col("withdrawal_count") /
                    col("total_routing_events") * 100
                ).otherwise(0),
                2
            )
        )

        .withColumn(
            "routing_activity_level",

            when(
                col("total_routing_events") >= 100,
                "HIGH_ACTIVITY"
            )

            .when(
                col("total_routing_events") >= 20,
                "MODERATE_ACTIVITY"
            )

            .otherwise(
                "LOW_ACTIVITY"
            )
        )

        .withColumn(
            "gold_dataset",
            lit("prefix_instability")
        )

        .withColumn(
            "gold_processed_at",
            current_timestamp()
        )

        .orderBy(
            col("total_routing_events").desc()
        )
    )

    print(
        "Prefix intelligence records:",
        result.count()
    )

    result.show(10, truncate=False)

    return result


# ============================================================
# 9. GOLD DATASET 3: AS PATH INTELLIGENCE
# ============================================================

def create_as_path_intelligence(df):

    print(
        "\nSTEP 7: CREATING AS PATH INTELLIGENCE"
    )

    result = (
        df

        .filter(
            col("origin_as").isNotNull()
        )

        .groupBy(
            "origin_as"
        )

        .agg(

            count("*").alias(
                "total_routing_events"
            ),

            spark_sum(
                "is_announcement"
            ).alias(
                "announcement_count"
            ),

            spark_sum(
                "is_withdrawal"
            ).alias(
                "withdrawal_count"
            ),

            avg(
                "as_path_length"
            ).alias(
                "average_as_path_length"
            ),

            spark_max(
                "as_path_length"
            ).alias(
                "maximum_as_path_length"
            ),

            countDistinct(
                "prefix"
            ).alias(
                "unique_prefixes"
            ),

            countDistinct(
                "peer_as"
            ).alias(
                "unique_peer_as"
            )
        )

        .withColumn(
            "average_as_path_length",

            spark_round(
                col("average_as_path_length"),
                2
            )
        )

        .withColumn(
            "gold_dataset",
            lit("as_path_intelligence")
        )

        .withColumn(
            "gold_processed_at",
            current_timestamp()
        )

        .orderBy(
            col("total_routing_events").desc()
        )
    )

    print(
        "AS path intelligence records:",
        result.count()
    )

    result.show(10, truncate=False)

    return result


# ============================================================
# 10. GOLD DATASET 4: COLLECTOR SUMMARY
# ============================================================

def create_collector_summary(df):

    print(
        "\nSTEP 8: CREATING COLLECTOR SUMMARY"
    )

    result = (
        df

        .groupBy(
            "collector",
            "address_family"
        )

        .agg(

            count("*").alias(
                "total_routing_events"
            ),

            spark_sum(
                "is_announcement"
            ).alias(
                "announcement_count"
            ),

            spark_sum(
                "is_withdrawal"
            ).alias(
                "withdrawal_count"
            ),

            countDistinct(
                "prefix"
            ).alias(
                "unique_prefixes"
            ),

            countDistinct(
                "peer_as"
            ).alias(
                "unique_peer_as"
            ),

            countDistinct(
                "origin_as"
            ).alias(
                "unique_origin_as"
            ),

            avg(
                "as_path_length"
            ).alias(
                "average_as_path_length"
            )
        )

        .withColumn(
            "withdrawal_percentage",

            spark_round(
                when(
                    col("total_routing_events") > 0,
                    col("withdrawal_count") /
                    col("total_routing_events") * 100
                ).otherwise(0),
                2
            )
        )

        .withColumn(
            "gold_dataset",
            lit("collector_summary")
        )

        .withColumn(
            "gold_processed_at",
            current_timestamp()
        )
    )

    print(
        "Collector summary records:",
        result.count()
    )

    result.show(10, truncate=False)

    return result


# ============================================================
# 11. SAVE GOLD DATASETS AS PARQUET
# ============================================================

def save_gold_datasets(datasets):

    print(
        "\nSTEP 9: SAVING GOLD DATASETS"
    )

    if LOCAL_OUTPUT_DIR.exists():

        shutil.rmtree(
            LOCAL_OUTPUT_DIR
        )

    LOCAL_GOLD_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    for dataset_name, dataset_df in datasets.items():

        output_path = (
            LOCAL_GOLD_DIR / dataset_name
        )

        dataset_df.write.mode(
            "overwrite"
        ).parquet(
            str(output_path)
        )

        print(
            "Saved:",
            dataset_name,
            "| Records:",
            dataset_df.count()
        )

    print("\nAll Gold datasets saved successfully")


# ============================================================
# 12. UPLOAD GOLD DATASETS TO SILO
# ============================================================

def upload_gold_datasets():

    print(
        "\nSTEP 10: UPLOADING GOLD DATASETS TO SILO"
    )

    uploaded_files = 0

    for file_path in LOCAL_GOLD_DIR.rglob("*.parquet"):

        relative_path = file_path.relative_to(
            LOCAL_GOLD_DIR
        )

        object_name = (
            GOLD_PREFIX +
            relative_path.as_posix()
        )

        s3_client.fput_object(
            GOLD_BUCKET,
            object_name,
            str(file_path)
        )

        uploaded_files += 1

        print(
            "Uploaded:",
            object_name
        )

    if uploaded_files == 0:

        raise RuntimeError(
            "No Gold Parquet files were uploaded"
        )

    print(
        "\nTotal Gold Parquet files uploaded:",
        uploaded_files
    )

    return uploaded_files


# ============================================================
# 13. CREATE GOLD QUALITY REPORT
# ============================================================

def create_quality_report(
    silver_count,
    datasets,
    uploaded_files
):

    print(
        "\nSTEP 11: CREATING GOLD QUALITY REPORT"
    )

    dataset_counts = {}

    for name, dataset_df in datasets.items():

        dataset_counts[name] = dataset_df.count()

    report = {

        "project": "INTERNET-NERVE",

        "source": "RIPE RIS",

        "collector": "rrc00",

        "processing_layer": "GOLD",

        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "silver_input_records": silver_count,

        "gold_datasets": dataset_counts,

        "uploaded_parquet_files": uploaded_files,

        "gold_prefix": GOLD_PREFIX,

        "business_objective": (
            "BGP Routing and Network Vulnerability Intelligence"
        ),

        "analytical_outputs": [
            "Hourly BGP announcements and withdrawals",
            "Prefix routing activity and withdrawal percentage",
            "AS path length and origin AS analysis",
            "Collector routing activity summary"
        ],

        "quality_checks": {
            "silver_input_not_empty": silver_count > 0,
            "gold_datasets_created": len(datasets) == 4,
            "gold_upload_successful": uploaded_files > 0
        }
    }

    report_path = QUALITY_REPORT_PATH

    with open(
        report_path,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            report,
            file,
            indent=4
        )

    object_name = (
        GOLD_PREFIX +
        "metadata/ris_gold_quality_report.json"
    )

    s3_client.fput_object(
        GOLD_BUCKET,
        object_name,
        str(report_path),
        content_type="application/json"
    )

    print(
        "Gold quality report uploaded:",
        object_name
    )

    return dataset_counts


# ============================================================
# 14. MAIN PIPELINE
# ============================================================

def main():

    print("=" * 70)

    print(
        "INTERNET-NERVE: RIPE RIS SILVER TO GOLD"
    )

    print("=" * 70)

    spark = None

    try:

        # STEP 1

        download_silver_data()

        # STEP 2

        spark = create_spark_session()

        # STEP 3

        silver_df = read_silver_data(spark)

        silver_count = silver_df.count()

        # STEP 4

        prepared_df = prepare_gold_input(
            silver_df
        )

        # STEP 5

        hourly_df = create_bgp_hourly_intelligence(
            prepared_df
        )

        # STEP 6

        prefix_df = create_prefix_instability(
            prepared_df
        )

        # STEP 7

        as_path_df = create_as_path_intelligence(
            prepared_df
        )

        # STEP 8

        collector_df = create_collector_summary(
            prepared_df
        )

        datasets = {

            "bgp_hourly_intelligence": hourly_df,

            "prefix_instability": prefix_df,

            "as_path_intelligence": as_path_df,

            "collector_summary": collector_df

        }

        # STEP 9

        save_gold_datasets(
            datasets
        )

        # STEP 10

        uploaded_files = upload_gold_datasets()

        # STEP 11

        dataset_counts = create_quality_report(
            silver_count,
            datasets,
            uploaded_files
        )

        # FINAL REPORT

        print("\n" + "=" * 70)

        print(
            "RIPE RIS GOLD PROCESSING COMPLETED"
        )

        print("=" * 70)

        print(
            "Silver input records:",
            silver_count
        )

        print("\nGOLD DATASET RECORD COUNTS:")

        for name, total in dataset_counts.items():

            print(
                name,
                ":",
                total
            )

        print(
            "\nUploaded Parquet files:",
            uploaded_files
        )

        print(
            "Gold bucket:",
            GOLD_BUCKET
        )

        print(
            "Gold prefix:",
            GOLD_PREFIX
        )

        print(
            "\nGOLD PROCESSING: SUCCESS"
        )

    except Exception as error:

        print(
            "\nRIPE RIS GOLD PROCESSING FAILED"
        )

        print(
            "ERROR:",
            str(error)
        )

        raise

    finally:

        if spark is not None:

            spark.stop()

            print(
                "\nSpark stopped"
            )


if __name__ == "__main__":

    main()
