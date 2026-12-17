
import requests
import json

API_URL = "https://atlas.ripe.net/api/v2/measurements/"

params = {
    "type": "ping",
    "status": 2,
    "page_size": 10
}

print("Connecting to RIPE Atlas API...")

try:
    response = requests.get(
        API_URL,
        params=params,
        timeout=30
    )

    print("HTTP STATUS:", response.status_code)

    if response.status_code != 200:
        print("API ERROR:")
        print(response.text)
        response.raise_for_status()

    data = response.json()

    print("\nAPI CONNECTION SUCCESSFUL")
    print("Total matching measurements:", data.get("count"))
    print("Results returned:", len(data.get("results", [])))

    if data.get("results"):
        print("\nFIRST MEASUREMENT:")
        print(json.dumps(data["results"][0], indent=4))

except requests.exceptions.RequestException as error:
    print("REQUEST FAILED:", error)
