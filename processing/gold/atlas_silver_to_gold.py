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
    round as spark_round,
    greatest,
)

# ==================================================
# 1. PROJECT CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

SILVER_BUCKET = "internet-nerve-silver"
GOLD_BUCKET = "internet-nerve-gold"
RUN_TIMESTAMP = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

LOCAL_INPUT = PROJECT_ROOT / "data" / "processed" / "gold_input"
LOCAL_OUTPUT = PROJECT_ROOT / "data" / "processed" / "gold_output"

s3_client = Minio(
    os.getenv("SILO_ENDPOINT", "localhost:9000"),
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False,
)


def get_latest_silver_prefix():
    prefixes = set()
    for obj in s3_client.list_objects(
        SILVER_BUCKET, prefix="ripe_atlas/", recursive=True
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


SILVER_PREFIX = get_latest_silver_prefix()


# ==================================================
# 2. DOWNLOAD SILVER DATA
# ==================================================

def download_silver_files():
    print("\nSTEP 1: DOWNLOADING SILVER DATA")
    LOCAL_INPUT.mkdir(parents=True, exist_ok=True)

    for file_path in LOCAL_INPUT.glob("*.parquet"):
        file_path.unlink()

    parquet_objects = [
        obj for obj in s3_client.list_objects(
            SILVER_BUCKET, prefix=SILVER_PREFIX, recursive=True
        )
        if obj.object_name.endswith(".parquet")
    ]

    if not parquet_objects:
        raise RuntimeError(f"No Silver Parquet files found under {SILVER_PREFIX}")

    for index, obj in enumerate(parquet_objects):
        # Prefix the filename to avoid collisions between folders.
        filename = f"{index}_{Path(obj.object_name).name}"
        local_path = LOCAL_INPUT / filename
        s3_client.fget_object(SILVER_BUCKET, obj.object_name, str(local_path))
        print("Downloaded:", obj.object_name)

    print("Silver Parquet files:", len(parquet_objects))


# ==================================================
# 3. SPARK SESSION AND SILVER VALIDATION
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
        "measurement_time_utc",
    ]
    missing = [name for name in required_columns if name not in df.columns]
    if missing:
        raise RuntimeError(f"Missing required Silver columns: {missing}")

    # Keep packet counters numeric and prevent null counters from breaking sums.
    df = (
        df.withColumn("packets_sent", col("packets_sent").cast("long"))
        .withColumn("packets_received", col("packets_received").cast("long"))
    )
    return df


# ==================================================
# 4. GOLD OBJECTIVE 1: PACKET LOSS ANALYSIS
# ==================================================

def build_packet_loss_gold(df):
    """
    Aggregate packet counters from ALL Silver rows.
    Do not filter by latency_valid: a packet result can be useful for
    packet-loss analysis even when its RTT is missing or invalid.
    """
    print("\nSTEP 4: BUILDING PACKET LOSS GOLD DATA")

    packet_rows = df.withColumn(
        "measurement_hour",
        date_trunc("hour", col("measurement_time_utc")),
    )

    packet_gold = (
        packet_rows
        .groupBy(
            "measurement_hour",
            "measurement_id",
            "destination_name",
            "destination_ip",
        )
        .agg(
            count("*").alias("measurement_records"),
            spark_sum("packets_sent").alias("total_packets_sent"),
            spark_sum("packets_received").alias("total_packets_received"),
            countDistinct("probe_id").alias("unique_probes"),
        )
        .withColumn(
            "total_packets_lost",
            greatest(
                col("total_packets_sent") - col("total_packets_received"),
                col("total_packets_sent") * 0,
            ),
        )
        .withColumn(
            "packet_loss_pct",
            when(
                col("total_packets_sent") > 0,
                spark_round(
                    col("total_packets_lost") / col("total_packets_sent") * 100,
                    3,
                ),
            ),
        )
        .withColumn(
            "packet_loss_status",
            when(col("packet_loss_pct") >= 5, "HIGH_PACKET_LOSS")
            .when(col("packet_loss_pct") >= 1, "ELEVATED_PACKET_LOSS")
            .otherwise("NORMAL"),
        )
        .withColumn("gold_generated_at", current_timestamp())
    )

    print("Packet-loss Gold records:", packet_gold.count())
    return packet_gold


# ==================================================
# 5. GOLD OBJECTIVE 2: NETWORK LATENCY ANALYSIS
# ==================================================

def build_latency_gold(df):
    print("\nSTEP 5: BUILDING NETWORK LATENCY GOLD DATA")

    valid_latency = df.filter(
        (col("latency_valid") == True)
        & col("avg_rtt").isNotNull()
        & (col("avg_rtt") > 0)
    ).withColumn(
        "measurement_hour",
        date_trunc("hour", col("measurement_time_utc")),
    )

    latency_gold = (
        valid_latency
        .groupBy(
            "measurement_hour",
            "measurement_id",
            "destination_name",
            "destination_ip",
        )
        .agg(
            count("*").alias("valid_latency_records"),
            spark_round(avg("avg_rtt"), 3).alias("average_latency_ms"),
            spark_round(
                percentile_approx("avg_rtt", 0.50), 3
            ).alias("median_latency_ms"),
            spark_round(
                percentile_approx("avg_rtt", 0.95), 3
            ).alias("p95_latency_ms"),
            spark_round(spark_min("avg_rtt"), 3).alias("minimum_latency_ms"),
            spark_round(spark_max("avg_rtt"), 3).alias("maximum_latency_ms"),
        )
        .withColumn(
            "latency_status",
            when(col("average_latency_ms") >= 200, "HIGH_LATENCY")
            .when(col("average_latency_ms") >= 100, "ELEVATED_LATENCY")
            .otherwise("NORMAL"),
        )
        .withColumn("gold_generated_at", current_timestamp())
    )

    print("Latency Gold records:", latency_gold.count())
    return latency_gold


# ==================================================
# 6. COMPATIBILITY DATASETS FOR THE EXISTING DASHBOARD
# ==================================================

def build_disruption_gold(df):
    """
    Keep the existing dashboard dataset name and schema family.
    Packet metrics are aggregated from every row; latency metrics use
    only valid positive RTT records. This prevents invalid RTT rows
    from being silently excluded from packet-loss totals.
    """
    print("\nSTEP 6: BUILDING COMBINED DISRUPTION GOLD DATA")

    packet = build_packet_loss_gold(df)
    latency = build_latency_gold(df)

    keys = [
        "measurement_hour",
        "measurement_id",
        "destination_name",
        "destination_ip",
    ]

    combined = (
        packet.join(latency, on=keys, how="left")
        .withColumn(
            "latency_status",
            when(col("average_latency_ms").isNull(), "NO_VALID_LATENCY")
            .when(col("average_latency_ms") >= 200, "HIGH_LATENCY")
            .when(col("average_latency_ms") >= 100, "ELEVATED_LATENCY")
            .otherwise("NORMAL"),
        )
        .withColumn("gold_generated_at", current_timestamp())
    )

    print("Combined disruption Gold records:", combined.count())
    return combined


# ==================================================
# 7. CONNECTIVITY SUMMARY DATASET
# ==================================================

def build_reliability_gold(df):
    print("\nSTEP 7: BUILDING CONNECTIVITY SUMMARY")

    reliability = (
        df.groupBy("measurement_id", "destination_name", "destination_ip")
        .agg(
            count("*").alias("total_measurement_records"),
            count(
                when(
                    (col("latency_valid") == True)
                    & col("avg_rtt").isNotNull()
                    & (col("avg_rtt") > 0),
                    1,
                )
            ).alias("valid_latency_records"),
            countDistinct("probe_id").alias("unique_probes"),
            spark_round(
                avg(
                    when(
                        (col("latency_valid") == True)
                        & col("avg_rtt").isNotNull()
                        & (col("avg_rtt") > 0),
                        col("avg_rtt"),
                    )
                ),
                3,
            ).alias("average_latency_ms"),
            spark_max(
                when(
                    (col("latency_valid") == True)
                    & col("avg_rtt").isNotNull()
                    & (col("avg_rtt") > 0),
                    col("avg_rtt"),
                )
            ).alias("maximum_latency_ms"),
            spark_sum("packets_sent").alias("total_packets_sent"),
            spark_sum("packets_received").alias("total_packets_received"),
        )
        .withColumn(
            "connectivity_success_pct",
            when(
                col("total_measurement_records") > 0,
                spark_round(
                    col("valid_latency_records")
                    / col("total_measurement_records") * 100,
                    2,
                ),
            ),
        )
        .withColumn(
            "total_packets_lost",
            greatest(
                col("total_packets_sent") - col("total_packets_received"),
                col("total_packets_sent") * 0,
            ),
        )
        .withColumn(
            "packet_loss_pct",
            when(
                col("total_packets_sent") > 0,
                spark_round(
                    col("total_packets_lost") / col("total_packets_sent") * 100,
                    3,
                ),
            ),
        )
        .withColumn("gold_generated_at", current_timestamp())
    )

    print("Connectivity summary records:", reliability.count())
    return reliability


# ==================================================
# 8. SAVE GOLD DATASETS
# ==================================================

def save_gold_datasets(disruption_df, reliability_df):
    print("\nSTEP 8: SAVING GOLD PARQUET DATASETS")

    disruption_path = LOCAL_OUTPUT / "disruption_intelligence"
    reliability_path = LOCAL_OUTPUT / "connectivity_reliability"

    for path in [disruption_path, reliability_path]:
        if path.exists():
            shutil.rmtree(path)

    disruption_df.write.mode("overwrite").parquet(str(disruption_path))
    reliability_df.write.mode("overwrite").parquet(str(reliability_path))

    print("Gold Parquet datasets saved locally")
    return disruption_path, reliability_path


# ==================================================
# 9. UPLOAD GOLD DATASETS TO SILO
# ==================================================

def upload_directory(local_directory, object_prefix):
    uploaded = 0
    for file_path in local_directory.rglob("*.parquet"):
        relative_path = file_path.relative_to(local_directory)
        object_name = object_prefix + relative_path.as_posix()
        s3_client.fput_object(GOLD_BUCKET, object_name, str(file_path))
        uploaded += 1
        print("Uploaded:", object_name)
    return uploaded


# ==================================================
# 10. GOLD QUALITY REPORT
# ==================================================

def create_quality_report(
    silver_count,
    disruption_count,
    reliability_count,
    uploaded_files,
):
    report = {
        "project": "INTERNET-NERVE",
        "source": "RIPE Atlas",
        "processing_layer": "Gold",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "silver_input_records": silver_count,
        "disruption_aggregate_records": disruption_count,
        "connectivity_summary_records": reliability_count,
        "uploaded_parquet_files": uploaded_files,
        "business_objectives": [
            {
                "objective": "Packet Loss Analysis",
                "metrics": [
                    "total_packets_sent",
                    "total_packets_received",
                    "total_packets_lost",
                    "packet_loss_pct",
                ],
            },
            {
                "objective": "Network Latency Analysis",
                "metrics": [
                    "average_latency_ms",
                    "maximum_latency_ms",
                    "median_latency_ms",
                    "p95_latency_ms",
                ],
            },
        ],
        "methodology_notes": [
            "Packet counters are aggregated from all Silver records, including rows with invalid or missing RTT.",
            "Latency statistics use only records marked latency_valid with a non-null positive avg_rtt.",
            "Packet loss percentage is (packets sent - packets received) / packets sent * 100.",
            "Negative packet-loss counts are clamped to zero to protect against malformed counters.",
        ],
        "limitations": [
            "RIPE Atlas ping data does not provide BGP route announcements or withdrawals.",
            "Regional analysis requires reliable probe geolocation data.",
            "Extreme latency values should be investigated as possible outliers or transient delays.",
        ],
    }

    report_path = LOCAL_OUTPUT / "gold_quality_report.json"
    with open(report_path, "w", encoding="utf-8") as file:
        json.dump(report, file, indent=4)

    s3_client.fput_object(
        GOLD_BUCKET,
        f"ripe_atlas/run_date={RUN_TIMESTAMP}/gold_quality_report.json",
        str(report_path),
    )
    print("Gold quality report uploaded")


# ==================================================
# 11. MAIN PIPELINE
# ==================================================

def main():
    print("=" * 60)
    print("INTERNET-NERVE: SILVER TO GOLD PIPELINE")
    print("=" * 60)

    LOCAL_OUTPUT.mkdir(parents=True, exist_ok=True)
    spark = None

    try:
        download_silver_files()
        spark = create_spark_session()

        silver_df = read_silver_data(spark)
        silver_count = silver_df.count()

        disruption_df = build_disruption_gold(silver_df)
        reliability_df = build_reliability_gold(silver_df)

        disruption_count = disruption_df.count()
        reliability_count = reliability_df.count()

        disruption_path, reliability_path = save_gold_datasets(
            disruption_df, reliability_df
        )

        prefix = f"ripe_atlas/run_date={RUN_TIMESTAMP}/"
        disruption_uploaded = upload_directory(
            disruption_path, prefix + "disruption_intelligence/"
        )
        reliability_uploaded = upload_directory(
            reliability_path, prefix + "connectivity_reliability/"
        )
        uploaded_files = disruption_uploaded + reliability_uploaded

        create_quality_report(
            silver_count,
            disruption_count,
            reliability_count,
            uploaded_files,
        )

        print("\n" + "=" * 60)
        print("GOLD PIPELINE COMPLETED")
        print("=" * 60)
        print("Silver input records:", silver_count)
        print("Disruption aggregates:", disruption_count)
        print("Connectivity summary aggregates:", reliability_count)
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
