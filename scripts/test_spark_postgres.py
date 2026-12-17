
import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession

# --------------------------------------------------
# 1. PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

JDBC_JAR = PROJECT_ROOT / "drivers" / "postgresql-42.7.15.jar"

ENV_FILE = PROJECT_ROOT / ".env"

# Load environment variables
load_dotenv(ENV_FILE)

# Use the currently activated Python virtual environment
os.environ["PYSPARK_PYTHON"] = os.sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = os.sys.executable

# Check JDBC driver
if not JDBC_JAR.exists():
    raise FileNotFoundError(
        f"PostgreSQL JDBC driver not found: {JDBC_JAR}"
    )

# Check database credentials
DB_USER = os.getenv("POSTGRES_USER")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD")

if not DB_USER or not DB_PASSWORD:
    raise ValueError(
        "PostgreSQL credentials are missing from .env"
    )

# --------------------------------------------------
# 2. SPARK SESSION
# --------------------------------------------------

print("\nStarting Apache Spark...")

spark = (
    SparkSession.builder
    .appName("InternetNerve-PostgreSQL-Connection-Test")
    .master("local[*]")
    .config(
        "spark.driver.extraClassPath",
        str(JDBC_JAR)
    )
    .config(
        "spark.executor.extraClassPath",
        str(JDBC_JAR)
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# --------------------------------------------------
# 3. POSTGRESQL CONNECTION
# --------------------------------------------------

try:

    jdbc_url = (
        "jdbc:postgresql://localhost:5433/internet_nerve"
    )

    connection_properties = {
        "user": DB_USER,
        "password": DB_PASSWORD,
        "driver": "org.postgresql.Driver"
    }

    print("\nConnecting Spark to PostgreSQL...")

    # --------------------------------------------------
    # 4. READ SAMPLE DATA
    # --------------------------------------------------

    query = """
    (
        SELECT
            measurement_id,
            probe_id,
            timestamp,
            destination_name,
            destination_ip,
            source_ip,
            protocol,
            address_family,
            packets_sent,
            packets_received,
            min_rtt,
            max_rtt,
            avg_rtt,
            result_details::text AS result_details
        FROM atlas_ping_results
        LIMIT 10
    ) AS atlas_sample
    """

    df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=query,
            properties=connection_properties
        )
    )

    # --------------------------------------------------
    # 5. DISPLAY RESULTS
    # --------------------------------------------------

    print("\n" + "=" * 55)
    print("SPARK POSTGRESQL CONNECTION SUCCESSFUL")
    print("=" * 55)

    print("\nDATAFRAME SCHEMA:")
    df.printSchema()

    print("\nSAMPLE RECORDS:")
    df.show(10, truncate=False)

    print("\nSAMPLE ROW COUNT:", df.count())

    print("SPARK VERSION:", spark.version)

    print("\nPOSTGRESQL CONNECTION TEST PASSED!")

except Exception as error:

    print("\nPOSTGRESQL CONNECTION TEST FAILED")
    print("ERROR:", str(error))

    raise

finally:

    # --------------------------------------------------
    # 6. STOP SPARK
    # --------------------------------------------------

    spark.stop()

    print("\nSpark session stopped.")
