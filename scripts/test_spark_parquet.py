
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

# Configure Python and Hadoop
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["HADOOP_HOME"] = r"C:\hadoop"

# Create Spark session
spark = (
    SparkSession.builder
    .appName("InternetNerve-Parquet-Test")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    print("\nCreating test DataFrame...")

    data = [
        (1, "RIPE Atlas", 25.5),
        (2, "RIPE Atlas", 32.8),
        (3, "RIPE Atlas", 18.2),
        (4, "RIPE Atlas", 45.1),
    ]

    columns = ["id", "source", "latency_ms"]

    df = spark.createDataFrame(data, columns)

    df.show()

    # Output location
    output_path = (
        Path(__file__).resolve().parents[1]
        / "data"
        / "samples"
        / "spark_parquet_test"
    )

    # Write Parquet
    print("\nWriting Parquet file...")

    df.write.mode("overwrite").parquet(str(output_path))

    print("PARQUET WRITE SUCCESSFUL!")

    # Read Parquet back
    print("\nReading Parquet file...")

    read_df = spark.read.parquet(str(output_path))

    read_df.show()

    print("VERIFIED RECORD COUNT:", read_df.count())

    if read_df.count() != 4:
        raise RuntimeError("Parquet verification failed!")

    print("\nSPARK PARQUET TEST PASSED!")

finally:
    spark.stop()
    print("\nSpark stopped.")
