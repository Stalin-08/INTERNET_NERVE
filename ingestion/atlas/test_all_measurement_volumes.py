
import requests
import time
from pathlib import Path
import csv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

IDS_FILE = PROJECT_ROOT / "data" / "samples" / "atlas_measurement_ids.txt"

OUTPUT_FILE = PROJECT_ROOT / "data" / "samples" / "atlas_volume_report.csv"

API_URL = "https://atlas.ripe.net/api/v2/measurements/"


def test_all_measurements():

    if not IDS_FILE.exists():
        print("Measurement ID file not found!")
        return

    with open(IDS_FILE, "r", encoding="utf-8") as file:
        measurement_ids = [
            line.strip()
            for line in file
            if line.strip()
        ]

    print("TOTAL MEASUREMENTS TO TEST:", len(measurement_ids))
    print("=" * 70)

    report = []
    total_records = 0
    successful = 0
    failed = 0

    for index, measurement_id in enumerate(measurement_ids, start=1):

        url = f"{API_URL}{measurement_id}/latest/"

        try:
            response = requests.get(
                url,
                params={"format": "json"},
                timeout=60
            )

            response.raise_for_status()
            records = response.json()

            if not isinstance(records, list):
                raise ValueError("Unexpected response format")

            count = len(records)
            total_records += count
            successful += 1

            report.append({
                "measurement_id": measurement_id,
                "record_count": count,
                "status": "success"
            })

            print(
                f"[{index}/{len(measurement_ids)}] "
                f"ID: {measurement_id} | Records: {count}"
            )

        except (requests.RequestException, ValueError) as error:

            failed += 1

            report.append({
                "measurement_id": measurement_id,
                "record_count": 0,
                "status": str(error)
            })

            print(
                f"[{index}/{len(measurement_ids)}] "
                f"ID: {measurement_id} | ERROR: {error}"
            )

        # Be considerate of the public API.
        time.sleep(1)

    with open(
        OUTPUT_FILE,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=[
                "measurement_id",
                "record_count",
                "status"
            ]
        )

        writer.writeheader()
        writer.writerows(report)

    print("\n" + "=" * 70)
    print("VOLUME TEST COMPLETED")
    print("Successful measurements:", successful)
    print("Failed measurements:", failed)
    print("Total returned records:", total_records)
    print("Report saved:", OUTPUT_FILE)


if __name__ == "__main__":
    test_all_measurements()
