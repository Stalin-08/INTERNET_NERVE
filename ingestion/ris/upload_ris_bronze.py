
import os
import json
from pathlib import Path
from datetime import datetime, timezone

from dotenv import load_dotenv
from minio import Minio


# ==========================================
# 1. PROJECT CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")

BUCKET = "internet-nerve-bronze"

RUN_TIMESTAMP = datetime.now(
    timezone.utc
).strftime("%Y%m%d_%H%M%S")

OBJECT_PREFIX = f"ripe_ris/ingestion_date={RUN_TIMESTAMP}/"

MRT_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ris"
    / "updates.20261214.2010.gz"
)

REPORT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "ris"
    / "bgp_extraction_report.json"
)


# ==========================================
# 2. CONNECT TO SILO
# ==========================================

client = Minio(
    "localhost:9000",
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False
)


# ==========================================
# 3. UPLOAD FILE
# ==========================================

def upload_file(file_path, object_name, content_type):

    if not file_path.exists():
        raise FileNotFoundError(file_path)

    client.fput_object(
        BUCKET,
        object_name,
        str(file_path),
        content_type=content_type
    )

    print("Uploaded:", object_name)


# ==========================================
# 4. VERIFY OBJECT
# ==========================================

def verify_object(object_name, expected_size):

    result = client.stat_object(
        BUCKET,
        object_name
    )

    print("\nVERIFICATION:")
    print("Object:", result.object_name)
    print("Stored size:", result.size)
    print("Expected size:", expected_size)

    if result.size != expected_size:
        raise RuntimeError(
            f"Size verification failed for {object_name}"
        )

    print("Verification: PASSED")


# ==========================================
# 5. MAIN
# ==========================================

def main():

    print("=" * 60)
    print("INTERNET-NERVE: RIPE RIS BRONZE UPLOAD")
    print("=" * 60)

    if not client.bucket_exists(BUCKET):
        raise RuntimeError(
            f"Bucket does not exist: {BUCKET}"
        )

    # Upload original raw MRT file.
    mrt_object = (
        OBJECT_PREFIX +
        "raw/" +
        MRT_FILE.name
    )

    upload_file(
        MRT_FILE,
        mrt_object,
        "application/gzip"
    )

    verify_object(
        mrt_object,
        MRT_FILE.stat().st_size
    )

    # Upload extraction report as metadata.
    report_object = (
        OBJECT_PREFIX +
        "metadata/bgp_extraction_report.json"
    )

    upload_file(
        REPORT_FILE,
        report_object,
        "application/json"
    )

    verify_object(
        report_object,
        REPORT_FILE.stat().st_size
    )

    print("\n" + "=" * 60)
    print("RIPE RIS BRONZE UPLOAD COMPLETED")
    print("=" * 60)

    print("Bucket:", BUCKET)
    print("Object prefix:", OBJECT_PREFIX)


if __name__ == "__main__":
    main()
