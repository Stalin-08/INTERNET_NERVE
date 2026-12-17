
import requests
import json
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.db_config import get_connection

# RIPE Atlas historical measurement
MEASUREMENT_ID = 1004

# One-hour historical time window tested successfully
START_TIMESTAMP = 1797194400
STOP_TIMESTAMP = 1797198000

API_URL = (
    f"https://atlas.ripe.net/api/v2/measurements/"
    f"{MEASUREMENT_ID}/results/"
)

BATCH_SIZE = 2000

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
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
)
ON CONFLICT (measurement_id, probe_id, timestamp)
DO NOTHING;
"""


def fetch_historical_results():

    params = {
        "start": START_TIMESTAMP,
        "stop": STOP_TIMESTAMP,
        "format": "json"
    }

    print("\nFETCHING HISTORICAL RIPE ATLAS DATA")
    print("Measurement ID:", MEASUREMENT_ID)
    print("Start timestamp:", START_TIMESTAMP)
    print("Stop timestamp:", STOP_TIMESTAMP)

    response = requests.get(
        API_URL,
        params=params,
        timeout=(10, 120)
    )

    response.raise_for_status()

    records = response.json()

    if not isinstance(records, list):
        raise ValueError("Unexpected RIPE Atlas response format")

    print("HTTP STATUS:", response.status_code)
    print("RECORDS RECEIVED:", len(records))

    return records


def convert_record(item):

    required_fields = [
        item.get("msm_id"),
        item.get("prb_id"),
        item.get("timestamp")
    ]

    if any(value is None for value in required_fields):
        return None

    return (
        item.get("msm_id"),
        item.get("prb_id"),
        item.get("timestamp"),
        item.get("dst_name"),
        item.get("dst_addr"),
        item.get("src_addr"),
        item.get("from"),
        item.get("proto"),
        item.get("af"),
        item.get("ttl"),
        item.get("size"),
        item.get("sent"),
        item.get("rcvd"),
        item.get("dup"),
        item.get("min"),
        item.get("max"),
        item.get("avg"),
        json.dumps(item.get("result")),
        item.get("type"),
        item.get("msm_name"),
        item.get("step"),
        item.get("stored_timestamp")
    )


def insert_historical_results(records):

    valid_records = []

    for item in records:
        converted = convert_record(item)

        if converted is not None:
            valid_records.append(converted)

    print("VALID RECORDS:", len(valid_records))
    print("INVALID RECORDS SKIPPED:", len(records) - len(valid_records))

    total_batches = (
        len(valid_records) + BATCH_SIZE - 1
    ) // BATCH_SIZE

    total_processed = 0

    with get_connection() as conn:

        with conn.cursor() as cur:

            for start in range(0, len(valid_records), BATCH_SIZE):

                batch = valid_records[
                    start:start + BATCH_SIZE
                ]

                cur.executemany(INSERT_SQL, batch)

                total_processed += len(batch)

                # Commit each batch so completed batches are preserved.
                conn.commit()

                print(
                    f"Batch {total_processed // BATCH_SIZE}"
                    f" of {total_batches} completed"
                    f" | Processed: {total_processed}"
                )

    print("\nDATABASE INSERTION FINISHED")


def verify_database():

    with get_connection() as conn:

        with conn.cursor() as cur:

            cur.execute("""
                SELECT COUNT(*)
                FROM atlas_ping_results;
            """)

            total = cur.fetchone()[0]

            cur.execute("""
                SELECT COUNT(*)
                FROM atlas_ping_results
                WHERE measurement_id = %s
                  AND timestamp >= %s
                  AND timestamp < %s;
            """, (
                MEASUREMENT_ID,
                START_TIMESTAMP,
                STOP_TIMESTAMP
            ))

            historical_count = cur.fetchone()[0]

    print("\nDATABASE VERIFICATION")
    print("Total database records:", total)
    print("Records in tested historical window:", historical_count)


def main():

    start_time = time.time()

    try:

        records = fetch_historical_results()

        if records:
            insert_historical_results(records)

        verify_database()

        elapsed = round(time.time() - start_time, 2)

        print("\nHISTORICAL INGESTION COMPLETED")
        print("Total execution time:", elapsed, "seconds")

    except requests.RequestException as error:

        print("\nRIPE ATLAS API ERROR:", error)

    except Exception as error:

        print("\nINGESTION ERROR:", error)
        raise


if __name__ == "__main__":
    main()
