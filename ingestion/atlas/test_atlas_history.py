
import requests
import time

MEASUREMENT_ID = 1001

API_URL = (
    f"https://atlas.ripe.net/api/v2/measurements/"
    f"{MEASUREMENT_ID}/results/"
)

params = {
    "start": 1797194400,
    "stop": 1797198000,
    "format": "json"
}

print("Testing a smaller historical time window...")

try:
    start_time = time.time()

    response = requests.get(
        API_URL,
        params=params,
        timeout=(10, 25)
    )

    print("HTTP STATUS:", response.status_code)

    response.raise_for_status()

    records = response.json()

    print("RECORDS RECEIVED:", len(records))
    print("REQUEST TIME:", round(time.time() - start_time, 2), "seconds")

    if records:
        print("\nFIRST RESULT:")
        print(records[0])

except requests.RequestException as error:
    print("API REQUEST FAILED:", error)

except ValueError as error:
    print("INVALID RESPONSE:", error)
