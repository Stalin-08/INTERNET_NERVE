
import requests
import json
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from config.db_config import get_connection

API_URL = "https://atlas.ripe.net/api/v2/measurements/1001/latest/"

def fetch_results():
    print("Fetching RIPE Atlas results...")

    response = requests.get(
        API_URL,
        params={"format": "json"},
        timeout=60
    )

    response.raise_for_status()

    data = response.json()

    if not isinstance(data, list):
        raise ValueError("Unexpected RIPE Atlas response format")

    print("Records received:", len(data))

    return data


def save_results(records):
    insert_sql = """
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

    inserted = 0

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

                cur.execute(insert_sql, values)

                if cur.rowcount == 1:
                    inserted += 1

    print("New records inserted:", inserted)
    print("Duplicate records skipped:", len(records) - inserted)


def main():
    records = fetch_results()

    if records:
        save_results(records)

    print("RIPE ATLAS INGESTION COMPLETED")


if __name__ == "__main__":
    main()
