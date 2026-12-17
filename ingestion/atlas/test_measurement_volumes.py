
import requests
import time

MEASUREMENT_IDS = [
    1001,
    1004,
    1005,
    1006,
    1008
]

BASE_URL = "https://atlas.ripe.net/api/v2/measurements/"

def test_measurement_volumes():

    total_records = 0

    print("\nTESTING RIPE ATLAS MEASUREMENT VOLUMES")
    print("=" * 65)

    for measurement_id in MEASUREMENT_IDS:

        url = f"{BASE_URL}{measurement_id}/latest/"

        try:
            response = requests.get(
                url,
                params={"format": "json"},
                timeout=60
            )

            response.raise_for_status()
            records = response.json()

            if not isinstance(records, list):
                print(f"ID {measurement_id}: Unexpected response format")
                continue

            record_count = len(records)
            total_records += record_count

            print(
                f"Measurement ID: {measurement_id}"
                f" | Records: {record_count}"
            )

        except requests.RequestException as error:
            print(f"ID {measurement_id}: API error: {error}")

        time.sleep(1)

    print("=" * 65)
    print("TOTAL RECORDS ACROSS TESTED MEASUREMENTS:", total_records)


if __name__ == "__main__":
    test_measurement_volumes()

