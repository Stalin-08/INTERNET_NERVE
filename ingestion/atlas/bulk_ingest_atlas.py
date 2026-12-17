
import requests
import json
import time
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.db_config import get_connection

IDS_FILE = (
    PROJECT_ROOT
    / "data"
    / "samples"
    / "atlas_high_volume_ids.txt"
)

API_URL = "https://atlas.ripe.net/api/v2/measurements/"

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


def fetch_measurement(measurement_id):

    url = f"{API_URL}{measurement_id}/latest/"

    for attempt in range(1, 4):

        try:
            response = requests.get(
                url,
                params={"format": "json"},
                timeout=90
            )

            response.raise_for_status()

            records = response.json()

            if not isinstance(records, list):
                raise ValueError("Unexpected API response")

            return records

        except (requests.RequestException, ValueError) as error:

            print(
                f"Measurement {measurement_id}: "
                f"Attempt {attempt}/3 failed: {error}"
            )

            if attempt < 3:
                time.sleep(5 * attempt)

    return None


def insert_records(records):

    inserted = 0
    skipped = 0

    with get_connection() as conn:

        with conn.cursor() as cur:

            for item in records:

                values = (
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

                cur.execute(INSERT_SQL, values)

                if cur.rowcount == 1:
                    inserted += 1
                else:
                    skipped += 1

    return inserted, skipped


def main():

    if not IDS_FILE.exists():
        print("Measurement ID file not found!")
        return

    with open(IDS_FILE, "r", encoding="utf-8") as file:
        measurement_ids = [
            line.strip()
            for line in file
            if line.strip()
        ]

    total_received = 0
    total_inserted = 0
    total_skipped = 0
    failed = 0

    print("\nSTARTING RIPE ATLAS BULK INGESTION")
    print("Measurements:", len(measurement_ids))
    print("=" * 70)

    for index, measurement_id in enumerate(measurement_ids, start=1):

        print(
            f"\n[{index}/{len(measurement_ids)}] "
            f"Fetching measurement {measurement_id}"
        )

        records = fetch_measurement(measurement_id)

        if records is None:
            failed += 1
            continue

        print("Records received:", len(records))

        total_received += len(records)

        if records:

            inserted, skipped = insert_records(records)

            total_inserted += inserted
            total_skipped += skipped

            print("New records inserted:", inserted)
            print("Duplicates skipped:", skipped)

        time.sleep(1)

    print("\n" + "=" * 70)
    print("BULK INGESTION COMPLETED")
    print("Total records received:", total_received)
    print("New records inserted:", total_inserted)
    print("Duplicates skipped:", total_skipped)
    print("Failed measurements:", failed)

    with get_connection() as conn:

        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM atlas_ping_results"
            )

            database_count = cur.fetchone()[0]

    print("TOTAL DATABASE RECORDS:", database_count)


if __name__ == "__main__":
    main()
