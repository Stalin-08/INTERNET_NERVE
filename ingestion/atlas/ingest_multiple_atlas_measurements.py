
import sys
import time
from pathlib import Path

import requests
import psycopg
from psycopg.types.json import Jsonb

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.db_config import get_connection

# Historical window already tested successfully
START_TIMESTAMP = 1797194400
STOP_TIMESTAMP = 1797198000

MEASUREMENT_FILE = (
    PROJECT_ROOT / "data" / "samples" / "atlas_next_measurements.txt"
)

TARGET_RECORD_COUNT = 1_000_000
BATCH_SIZE = 2000
MAX_RETRIES = 3

API_URL = "https://atlas.ripe.net/api/v2/measurements/{}/results/"

INSERT_SQL = """
INSERT INTO atlas_ping_results (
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
    result_details,
    measurement_type,
    measurement_name,
    measurement_interval,
    stored_timestamp
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
)
ON CONFLICT (measurement_id, probe_id, timestamp)
DO NOTHING
"""


def to_int(value):
    try:
        return int(value) if value is not None else None
    except (ValueError, TypeError):
        return None


def to_float(value):
    try:
        return float(value) if value is not None else None
    except (ValueError, TypeError):
        return None


def get_database_count():
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM atlas_ping_results")
            return cur.fetchone()[0]


def fetch_measurement(measurement_id):
    url = API_URL.format(measurement_id)

    params = {
        "start": START_TIMESTAMP,
        "stop": STOP_TIMESTAMP,
        "format": "json",
    }

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            print(f"Downloading measurement {measurement_id}...")
            response = requests.get(url, params=params, timeout=180)
            response.raise_for_status()

            data = response.json()

            if not isinstance(data, list):
                raise ValueError("Unexpected API response format")

            return data

        except Exception as error:
            print(
                f"Attempt {attempt}/{MAX_RETRIES} failed: {error}"
            )

            if attempt < MAX_RETRIES:
                time.sleep(5 * attempt)

    raise RuntimeError(
        f"Could not download measurement {measurement_id}"
    )


def convert_record(record):
    measurement_id = to_int(record.get("msm_id"))
    probe_id = to_int(record.get("prb_id"))
    timestamp = to_int(record.get("timestamp"))

    if measurement_id is None or probe_id is None or timestamp is None:
        return None

    result_details = record.get("result")

    return (
        measurement_id,
        probe_id,
        timestamp,
        record.get("dst_name"),
        record.get("dst_addr"),
        record.get("src_addr"),
        record.get("from"),
        record.get("proto"),
        to_int(record.get("af")),
        to_int(record.get("ttl")),
        to_int(record.get("size")),
        to_int(record.get("sent")),
        to_int(record.get("rcvd")),
        to_int(record.get("dup")),
        to_float(record.get("min")),
        to_float(record.get("max")),
        to_float(record.get("avg")),
        Jsonb(result_details),
        record.get("type"),
        record.get("msm_name"),
        to_int(record.get("step")),
        to_int(record.get("stored_timestamp")),
    )


def ingest_measurement(measurement_id):
    records = fetch_measurement(measurement_id)

    print(f"API records received: {len(records):,}")

    valid_rows = []
    invalid_records = 0

    for record in records:
        row = convert_record(record)

        if row is None:
            invalid_records += 1
        else:
            valid_rows.append(row)

    inserted_records = 0

    for start in range(0, len(valid_rows), BATCH_SIZE):
        batch = valid_rows[start:start + BATCH_SIZE]

        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.executemany(INSERT_SQL, batch)
                inserted_records += cur.rowcount

        batch_number = (start // BATCH_SIZE) + 1
        total_batches = (
            len(valid_rows) + BATCH_SIZE - 1
        ) // BATCH_SIZE

        print(
            f"Measurement {measurement_id}: "
            f"batch {batch_number}/{total_batches} completed"
        )

    skipped_records = len(valid_rows) - inserted_records

    print(f"\nMeasurement {measurement_id} completed")
    print(f"Valid records:       {len(valid_rows):,}")
    print(f"Invalid records:     {invalid_records:,}")
    print(f"New records inserted:{inserted_records:>10,}")
    print(f"Existing records skipped: {skipped_records:,}")

    return inserted_records


def main():
    if not MEASUREMENT_FILE.exists():
        raise FileNotFoundError(
            f"Measurement file not found: {MEASUREMENT_FILE}"
        )

    measurement_ids = [
        line.strip()
        for line in MEASUREMENT_FILE.read_text().splitlines()
        if line.strip()
    ]

    initial_count = get_database_count()

    print("=" * 55)
    print("INTERNET NERVE - RIPE ATLAS BULK INGESTION")
    print("=" * 55)
    print(f"Starting database records: {initial_count:,}")
    print(f"Target database records:   {TARGET_RECORD_COUNT:,}")
    print(f"Measurements to process:   {len(measurement_ids)}")

    if initial_count >= TARGET_RECORD_COUNT:
        print("Target already reached. Nothing to ingest.")
        return

    for measurement_id in measurement_ids:
        current_count = get_database_count()

        if current_count >= TARGET_RECORD_COUNT:
            print("\nTarget of one million records reached!")
            break

        print("\n" + "=" * 55)
        print(f"PROCESSING MEASUREMENT: {measurement_id}")
        print("=" * 55)

        try:
            ingest_measurement(int(measurement_id))
        except Exception as error:
            print(
                f"FAILED measurement {measurement_id}: {error}"
            )
            continue

        current_count = get_database_count()

        print(f"Current database total: {current_count:,}")
        print(
            f"Progress: {current_count / TARGET_RECORD_COUNT * 100:.2f}%"
        )

    final_count = get_database_count()

    print("\n" + "=" * 55)
    print("INGESTION SUMMARY")
    print("=" * 55)
    print(f"Initial records: {initial_count:,}")
    print(f"Final records:   {final_count:,}")
    print(f"New records:     {final_count - initial_count:,}")
    print(f"Target reached:  {final_count >= TARGET_RECORD_COUNT}")


if __name__ == "__main__":
    main()
