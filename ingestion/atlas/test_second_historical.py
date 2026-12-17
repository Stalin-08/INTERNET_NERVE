
import requests
from datetime import datetime, timezone

MEASUREMENT_ID = 1004

START_TIMESTAMP = 1797194400
STOP_TIMESTAMP = 1797198000

API_URL = (
    f"https://atlas.ripe.net/api/v2/measurements/"
    f"{MEASUREMENT_ID}/results/"
)

params = {
    "start": START_TIMESTAMP,
    "stop": STOP_TIMESTAMP,
    "format": "json"
}

print("TESTING SECOND HISTORICAL MEASUREMENT")
print("Measurement ID:", MEASUREMENT_ID)

try:
    response = requests.get(
        API_URL,
        params=params,
        timeout=(10, 90)
    )

    response.raise_for_status()

    records = response.json()

    print("HTTP STATUS:", response.status_code)
    print("RECORDS RECEIVED:", len(records))

    if records:
        timestamps = [
            record["timestamp"]
            for record in records
            if record.get("timestamp") is not None
        ]

        print("FIRST RECORD:", records[0])
        print("EARLIEST RESULT:", datetime.fromtimestamp(
            min(timestamps), timezone.utc
        ))
        print("LATEST RESULT:", datetime.fromtimestamp(
            max(timestamps), timezone.utc
        ))

except requests.RequestException as error:
    print("API ERROR:", error)

except (ValueError, KeyError) as error:
    print("DATA ERROR:", error)
