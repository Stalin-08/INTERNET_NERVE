
import requests
import json

MEASUREMENT_ID = 1001

API_URL = (
    f"https://atlas.ripe.net/api/v2/measurements/"
    f"{MEASUREMENT_ID}/latest/"
)

params = {
    "versions": 1,
    "lookback_days": 1,
    "format": "json"
}

print("Connecting to RIPE Atlas Latest Results API...")
print("Measurement ID:", MEASUREMENT_ID)

try:
    response = requests.get(
        API_URL,
        params=params,
        timeout=(10, 30)
    )

    print("HTTP STATUS:", response.status_code)
    response.raise_for_status()

    data = response.json()

    print("\nAPI CONNECTION SUCCESSFUL")
    print("Response type:", type(data).__name__)

    # Handle the actual JSON response structure
    if isinstance(data, list):
        results = data

    elif isinstance(data, dict):
        if isinstance(data.get("results"), list):
            results = data["results"]
        else:
            results = list(data.values())

    else:
        results = []

    print("RESULTS RETURNED:", len(results))

    if results:
        print("\nFIRST ACTUAL MEASUREMENT RESULT:")
        print(json.dumps(results[0], indent=4))

        print("\nAVAILABLE FIELDS:")
        if isinstance(results[0], dict):
            print(list(results[0].keys()))

    else:
        print("No recent results returned.")

except requests.exceptions.Timeout:
    print("REQUEST TIMED OUT.")

except requests.exceptions.RequestException as error:
    print("REQUEST FAILED:", error)

except ValueError as error:
    print("JSON PARSING FAILED:", error)

