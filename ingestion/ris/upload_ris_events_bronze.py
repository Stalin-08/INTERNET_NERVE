
import os
from pathlib import Path
from dotenv import load_dotenv
from minio import Minio

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")

BUCKET = "internet-nerve-bronze"

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "processed"
    / "ris"
    / "bgp_events.jsonl"
)

OBJECT_NAME = (
    "ripe_ris/ingestion_date=20261214_202624/"
    "extracted_events/bgp_events.jsonl"
)

client = Minio(
    "localhost:9000",
    access_key=os.getenv("MINIO_ROOT_USER"),
    secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
    secure=False
)


def main():

    print("=" * 60)
    print("RIPE RIS: UPLOAD EXTRACTED EVENTS TO BRONZE")
    print("=" * 60)

    if not INPUT_FILE.exists():
        raise FileNotFoundError(INPUT_FILE)

    file_size = INPUT_FILE.stat().st_size

    print("Input file:", INPUT_FILE)
    print("File size:", file_size, "bytes")

    client.fput_object(
        BUCKET,
        OBJECT_NAME,
        str(INPUT_FILE),
        content_type="application/x-ndjson"
    )

    stored = client.stat_object(
        BUCKET,
        OBJECT_NAME
    )

    print("\nUPLOAD VERIFICATION")
    print("Object:", stored.object_name)
    print("Stored size:", stored.size)

    if stored.size != file_size:
        raise RuntimeError("Uploaded file size does not match")

    print("\nBRONZE EVENT UPLOAD SUCCESSFUL")
    print("Bucket:", BUCKET)
    print("Object:", OBJECT_NAME)


if __name__ == "__main__":
    main()
