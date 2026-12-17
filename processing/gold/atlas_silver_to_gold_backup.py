
import os
import json
from pathlib import Path
from datetime import datetime, timezone

from dotenv import load_dotenv
from minio import Minio

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    count,
    countDistinct,
    avg,
    min as spark_min,
    max as spark_max,
    percentile_approx,
    sum as spark_sum,
    when,
    date_trunc,
    current_timestamp,
    round as spark_round
)

# ==================================================
# 1. PROJECT CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

SILVER_BUCKET = "internet-nerve-silver"
GOLD_BUCKET = "internet-nerve-gold"

def get_latest_silver_prefix():

    prefixes = set()

    for obj in s3_client.list_objects(
        SILVER_BUCKET,
        prefix="ripe_atlas/",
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
        raise RuntimeError("No Atlas Silver cleaned Parquet runs found")

    return max(prefixes)



RUN_TIMESTAMP = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

LOCAL_INPUT = PROJECT_ROOT / "data" / "processed" / "gold_input"
LOCAL_OUTPUT = PROJECT_ROOT / "data" / "processed" / "gold_output"

# ==================================================
# 2. S3 STORAGE CONNECTION
# ==================================================

s3_client = Minio(
    "localhost:9000",
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False
)


SILVER_PREFIX = get_latest_silver_prefix()


# ==================================================
# 3. DOWNLOAD SILVER DATA
# ==================================================

def download_silver_files():

    print("\nSTEP 1: DOWNLOADING SILVER DATA")

    LOCAL_INPUT.mkdir(parents=True, exist_ok=True)

    # Remove previous downloaded files to avoid
    # accidentally reading stale Parquet data.
    for file_path in LOCAL_INPUT.glob("*.parquet"):
        file_path.unlink()

    objects = list(
        s3_client.list_objects(
            SILVER_BUCKET,
            prefix=SILVER_PREFIX,
            recursive=True
        )
    )

    parquet_objects = [
        obj for obj in objects
        if obj.object_name.endswith(".parquet")
    ]

    if not parquet_objects:
        raise RuntimeError(
            f"No Silver Parquet files found under {SILVER_PREFIX}"
        )

    for obj in parquet_objects:

        filename = obj.object_name.split("/")[-1]
        local_path = LOCAL_INPUT / filename

        s3_client.fget_object(
            SILVER_BUCKET,
            obj.object_name,
            str(local_path)
        )

        print("Downloaded:", obj.object_name)

    print("Silver Parquet files:", len(parquet_objects))


# ==================================================
# 4. CREATE SPARK SESSION
# ==================================================

def create_spark_session():

    print("\nSTEP 2: STARTING SPARK")

    spark = (
        SparkSession.builder
        .appName("InternetNerve-Silver-to-Gold")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Spark version:", spark.version)

    return spark


# ==================================================
# 5. READ SILVER DATA
# ==================================================

def read_silver_data(spark):

    print("\nSTEP 3: READING SILVER PARQUET")

    df = spark.read.parquet(str(LOCAL_INPUT))

    total_records = df.count()

    print("Silver records:", total_records)

    if total_records == 0:
        raise RuntimeError("Silver dataset is empty")

    required_columns = [
        "measurement_id",
        "probe_id",
        "timestamp",
        "destination_name",
        "avg_rtt",
        "packets_sent",
        "packets_received",
        "latency_valid",
        "packet_loss_pct",
        "measurement_time_utc"
    ]

    missing = [
        name for name in required_columns
        if name not in df.columns
    ]

    if missing:
        raise RuntimeError(
            f"Missing required Silver columns: {missing}"
        )

    return df


# ==================================================
# 6. GOLD OBJECTIVE 1:
# INTERNET DISRUPTION INTELLIGENCE
# ==================================================

def build_disruption_gold(df):

    print("\nSTEP 4: BUILDING DISRUPTION INTELLIGENCE")

    valid_latency = df.filter(
        (col("latency_valid") == True) &
        col("avg_rtt").isNotNull() &
        (col("avg_rtt") > 0)
    )

    hourly = (
        valid_latency
        .withColumn(
            "measurement_hour",
            date_trunc(
                "hour",
                col("measurement_time_utc")
            )
        )
        .groupBy(
            "measurement_hour",
            "measurement_id",
            "destination_name",
            "destination_ip"
        )
        .agg(
            count("*").alias("valid_latency_records"),

            spark_round(
                avg("avg_rtt"), 3
            ).alias("average_latency_ms"),

            spark_round(
                percentile_approx("avg_rtt", 0.50),
                3
            ).alias("median_latency_ms"),

            spark_round(
                percentile_approx("avg_rtt", 0.95),
                3
            ).alias("p95_latency_ms"),

            spark_round(
                spark_min("avg_rtt"), 3
            ).alias("minimum_latency_ms"),

            spark_round(
                spark_max("avg_rtt"), 3
            ).alias("maximum_latency_ms"),

            spark_sum("packets_sent").alias(
                "total_packets_sent"
            ),

            spark_sum("packets_received").alias(
                "total_packets_received"
            )
        )
    )

    hourly = (
        hourly
        .withColumn(
            "packet_loss_pct",
            when(
                col("total_packets_sent") > 0,
                spark_round(
                    (
                        col("total_packets_sent") -
                        col("total_packets_received")
                    ) / col("total_packets_sent") * 100,
                    3
                )
            )
        )
        .withColumn(
            "latency_status",
            when(
                col("average_latency_ms") >= 200,
                "HIGH_LATENCY"
            )
            .when(
                col("average_latency_ms") >= 100,
                "ELEVATED_LATENCY"
            )
            .otherwise("NORMAL")
        )
        .withColumn(
            "packet_loss_status",
            when(
                col("packet_loss_pct") >= 5,
                "HIGH_PACKET_LOSS"
            )
            .when(
                col("packet_loss_pct") >= 1,
                "ELEVATED_PACKET_LOSS"
            )
            .otherwise("NORMAL")
        )
        .withColumn(
            "gold_generated_at",
            current_timestamp()
        )
    )

    print("Hourly disruption records:", hourly.count())

    return hourly


# ==================================================
# 7. GOLD OBJECTIVE 2:
# CONNECTIVITY RELIABILITY INTELLIGENCE
# ==================================================

def build_reliability_gold(df):

    print("\nSTEP 5: BUILDING CONNECTIVITY RELIABILITY")

    reliability = (
        df.groupBy(
            "measurement_id",
            "destination_name",
            "destination_ip"
        )
        .agg(
            count("*").alias(
                "total_measurement_records"
            ),

            count(
                when(col("latency_valid") == True, 1)
            ).alias(
                "valid_latency_records"
            ),

            count(
                when(
                    (col("latency_valid") == False) |
                    col("avg_rtt").isNull() |
                    (col("avg_rtt") <= 0),
                    1
                )
            ).alias(
                "invalid_latency_records"
            ),

            spark_round(
                avg(
                    when(
                        col("latency_valid") == True,
                        col("avg_rtt")
                    )
                ),
                3
            ).alias("average_latency_ms"),

            spark_sum("packets_sent").alias(
                "total_packets_sent"
            ),

            spark_sum("packets_received").alias(
                "total_packets_received"
            ),

            countDistinct("probe_id").alias(
                "unique_probes"
            )
        )
    )

    reliability = (
        reliability
        .withColumn(
            "connectivity_success_pct",
            spark_round(
                col("valid_latency_records") /
                col("total_measurement_records") * 100,
                2
            )
        )
        .withColumn(
            "packet_loss_pct",
            when(
                col("total_packets_sent") > 0,
                spark_round(
                    (
                        col("total_packets_sent") -
                        col("total_packets_received")
                    ) / col("total_packets_sent") * 100,
                    3
                )
            )
        )
        .withColumn(
            "reliability_status",
            when(
                col("connectivity_success_pct") < 90,
                "LOW_CONNECTIVITY"
            )
            .when(
                col("connectivity_success_pct") < 98,
                "MODERATE_CONNECTIVITY"
            )
            .otherwise("HIGH_CONNECTIVITY")
        )
        .withColumn(
            "gold_generated_at",
            current_timestamp()
        )
    )

    print(
        "Connectivity reliability records:",
        reliability.count()
    )

    return reliability


# ==================================================
# 8. SAVE GOLD DATASETS
# ==================================================

def save_gold_datasets(disruption_df, reliability_df):

    print("\nSTEP 6: SAVING GOLD PARQUET DATASETS")

    disruption_path = (
        LOCAL_OUTPUT / "disruption_intelligence"
    )

    reliability_path = (
        LOCAL_OUTPUT / "connectivity_reliability"
    )

    # Clear previous output before writing.
    for path in [disruption_path, reliability_path]:
        if path.exists():
            import shutil
            shutil.rmtree(path)

    disruption_df.write.mode("overwrite").parquet(
        str(disruption_path)
    )

    reliability_df.write.mode("overwrite").parquet(
        str(reliability_path)
    )

    print("Gold Parquet datasets saved locally")

    return disruption_path, reliability_path


# ==================================================
# 9. UPLOAD GOLD DATASETS TO SILO
# ==================================================

def upload_directory(local_directory, object_prefix):

    uploaded = 0

    for file_path in local_directory.rglob("*.parquet"):

        relative_path = file_path.relative_to(
            local_directory
        )

        object_name = (
            object_prefix +
            relative_path.as_posix()
        )

        s3_client.fput_object(
            GOLD_BUCKET,
            object_name,
            str(file_path)
        )

        uploaded += 1

        print("Uploaded:", object_name)

    return uploaded


# ==================================================
# 10. CREATE GOLD QUALITY REPORT
# ==================================================

def create_quality_report(
    silver_count,
    disruption_count,
    reliability_count,
    uploaded_files
):

    report = {
        "project": "INTERNET-NERVE",
        "source": "RIPE Atlas",
        "processing_layer": "Gold",
        "generated_at_utc": datetime.now(
            timezone.utc
        ).isoformat(),

        "silver_input_records": silver_count,

        "disruption_aggregate_records": disruption_count,

        "connectivity_reliability_records": reliability_count,

        "uploaded_parquet_files": uploaded_files,

        "business_objectives": [
            "Internet Disruption Intelligence",
            "Atlas-based Connectivity Reliability Intelligence"
        ],

        "limitations": [
            "RIPE Atlas ping data does not provide BGP route announcements or withdrawals.",
            "Regional analysis requires reliable probe geolocation data.",
            "Latency thresholds are configurable analytical indicators, not proof of an outage."
        ]
    }

    report_path = (
        LOCAL_OUTPUT / "gold_quality_report.json"
    )

    with open(
        report_path,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(report, file, indent=4)

    s3_client.fput_object(
        GOLD_BUCKET,
        (
            f"ripe_atlas/run_date={RUN_TIMESTAMP}/"
            "gold_quality_report.json"
        ),
        str(report_path)
    )

    print("Gold quality report uploaded")


# ==================================================
# 11. MAIN PIPELINE
# ==================================================

def main():

    print("=" * 60)
    print("INTERNET-NERVE: SILVER TO GOLD PIPELINE")
    print("=" * 60)

    LOCAL_OUTPUT.mkdir(
        parents=True,
        exist_ok=True
    )

    spark = None

    try:

        download_silver_files()

        spark = create_spark_session()

        silver_df = read_silver_data(spark)

        silver_count = silver_df.count()

        disruption_df = build_disruption_gold(
            silver_df
        )

        reliability_df = build_reliability_gold(
            silver_df
        )

        disruption_count = disruption_df.count()

        reliability_count = reliability_df.count()

        disruption_path, reliability_path = (
            save_gold_datasets(
                disruption_df,
                reliability_df
            )
        )

        prefix = (
            f"ripe_atlas/run_date={RUN_TIMESTAMP}/"
        )

        disruption_uploaded = upload_directory(
            disruption_path,
            prefix + "disruption_intelligence/"
        )

        reliability_uploaded = upload_directory(
            reliability_path,
            prefix + "connectivity_reliability/"
        )

        uploaded_files = (
            disruption_uploaded +
            reliability_uploaded
        )

        create_quality_report(
            silver_count,
            disruption_count,
            reliability_count,
            uploaded_files
        )

        print("\n" + "=" * 60)
        print("GOLD PIPELINE COMPLETED")
        print("=" * 60)

        print("Silver input records:", silver_count)

        print(
            "Disruption aggregates:",
            disruption_count
        )

        print(
            "Reliability aggregates:",
            reliability_count
        )

        print("Uploaded Parquet files:", uploaded_files)

        print("Gold bucket:", GOLD_BUCKET)

        print("Gold prefix:", prefix)

    except Exception as error:

        print("\nGOLD PIPELINE FAILED")
        print("ERROR:", str(error))
        raise

    finally:

        if spark is not None:
            spark.stop()
            print("\nSpark stopped")


if __name__ == "__main__":
    main()
