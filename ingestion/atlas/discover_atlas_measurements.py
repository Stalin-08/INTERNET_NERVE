
import requests
from pathlib import Path

API_URL = "https://atlas.ripe.net/api/v2/measurements/"

# Project directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Output file
OUTPUT_FILE = PROJECT_ROOT / "data" / "samples" / "atlas_measurement_ids.txt"


def discover_measurements():

    params = {
        "type": "ping",
        "status": 2,
        "page_size": 100
    }

    print("\nDiscovering RIPE Atlas ping measurements...")
    print("=" * 75)

    try:
        response = requests.get(
            API_URL,
            params=params,
            timeout=60
        )

        response.raise_for_status()

        data = response.json()

        measurements = data.get("results", [])

        print("\nTOTAL MATCHING MEASUREMENTS:", data.get("count"))
        print("MEASUREMENTS RETRIEVED:", len(measurements))

        print("\nAVAILABLE MEASUREMENTS")
        print("-" * 75)

        measurement_ids = []

        for measurement in measurements:

            measurement_id = measurement.get("id")

            if measurement_id is not None:
                measurement_ids.append(measurement_id)

            print(
                "ID:", measurement_id,
                "| Target:", measurement.get("target"),
                "| Type:", measurement.get("type"),
                "| Interval:", measurement.get("interval")
            )

        # Create output directory if it does not exist
        OUTPUT_FILE.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        # Save measurement IDs
        with open(
            OUTPUT_FILE,
            "w",
            encoding="utf-8"
        ) as file:

            for measurement_id in measurement_ids:
                file.write(f"{measurement_id}\n")

        print("-" * 75)

        print("\nDISCOVERY COMPLETED SUCCESSFULLY")

        print("TOTAL IDs SAVED:", len(measurement_ids))

        print("FILE LOCATION:", OUTPUT_FILE)

    except requests.RequestException as error:

        print("\nRIPE ATLAS API ERROR:", error)

    except (ValueError, KeyError) as error:

        print("\nDATA PROCESSING ERROR:", error)


if __name__ == "__main__":
    discover_measurements()
