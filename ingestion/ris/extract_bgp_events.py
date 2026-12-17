
import gzip
import json
from pathlib import Path
from collections import Counter

import mrtparse


# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ris"
    / "updates.20261214.2010.gz"
)

OUTPUT_DIR = PROJECT_ROOT / "data" / "processed" / "ris"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_FILE = OUTPUT_DIR / "bgp_events.jsonl"
REPORT_FILE = OUTPUT_DIR / "bgp_extraction_report.json"


# ==================================================
# 2. HELPER FUNCTIONS
# ==================================================

def get_type_name(value):

    if isinstance(value, dict) and value:
        return str(next(iter(value.values())))

    return None


def extract_path_attributes(attributes):

    result = {
        "as_path": [],
        "next_hop": None,
        "origin": None,
        "communities": []
    }

    for attribute in attributes or []:

        attribute_type = attribute.get("type", {})
        attribute_value = attribute.get("value")

        name = get_type_name(attribute_type)

        if name == "AS_PATH":

            if isinstance(attribute_value, list):

                for segment in attribute_value:

                    if isinstance(segment, dict):

                        values = segment.get("value", [])

                        if isinstance(values, list):
                            result["as_path"].extend(
                                str(value) for value in values
                            )

        elif name == "NEXT_HOP":

            result["next_hop"] = attribute_value

        elif name == "ORIGIN":

            result["origin"] = get_type_name(
                attribute_value
            )

        elif name == "COMMUNITY":

            if isinstance(attribute_value, list):
                result["communities"] = [
                    str(value) for value in attribute_value
                ]

    if result["as_path"]:
        result["origin_as"] = result["as_path"][-1]
    else:
        result["origin_as"] = None

    return result


def make_event(
    event_type,
    prefix_info,
    data,
    path_attributes,
    message_number
):

    prefix = prefix_info.get("prefix")
    prefix_length = prefix_info.get("length")

    return {
        "event_timestamp": data.get("timestamp"),
        "event_type": event_type,
        "prefix": prefix,
        "prefix_length": prefix_length,
        "peer_as": data.get("peer_as"),
        "local_as": data.get("local_as"),
        "peer_ip": data.get("peer_ip"),
        "local_ip": data.get("local_ip"),
        "address_family": data.get("afi"),
        "mrt_subtype": get_type_name(data.get("subtype")),
        "as_path": path_attributes["as_path"],
        "as_path_length": len(path_attributes["as_path"]),
        "origin_as": path_attributes["origin_as"],
        "origin": path_attributes["origin"],
        "next_hop": path_attributes["next_hop"],
        "communities": path_attributes["communities"],
        "mrt_message_number": message_number,
        "data_source": "RIPE RIS",
        "collector": "rrc00"
    }


# ==================================================
# 3. EXTRACT BGP EVENTS
# ==================================================

def extract_events():

    print("=" * 60)
    print("INTERNET-NERVE: BGP EVENT EXTRACTION")
    print("=" * 60)

    if not INPUT_FILE.exists():
        raise FileNotFoundError(INPUT_FILE)

    mrt_records = 0
    update_messages = 0

    event_counts = Counter()

    print("\nReading:", INPUT_FILE.name)

    with gzip.open(INPUT_FILE, "rb") as source, \
            open(OUTPUT_FILE, "w", encoding="utf-8") as output:

        for entry in mrtparse.Reader(source):

            mrt_records += 1

            data = entry.data

            message = data.get("bgp_message")

            if not isinstance(message, dict):
                continue

            # BGP message type 2 = UPDATE
            message_type = message.get("type")

            if get_type_name(message_type) != "UPDATE":
                continue

            update_messages += 1

            path_attributes = extract_path_attributes(
                message.get("path_attributes", [])
            )

            # Extract announced prefixes
            for prefix_info in message.get("nlri") or []:

                event = make_event(
                    "ANNOUNCEMENT",
                    prefix_info,
                    data,
                    path_attributes,
                    mrt_records
                )

                output.write(
                    json.dumps(event) + "\n"
                )

                event_counts["ANNOUNCEMENT"] += 1

            # Extract withdrawn prefixes
            for prefix_info in message.get("withdrawn_routes") or []:

                event = make_event(
                    "WITHDRAWAL",
                    prefix_info,
                    data,
                    path_attributes,
                    mrt_records
                )

                output.write(
                    json.dumps(event) + "\n"
                )

                event_counts["WITHDRAWAL"] += 1

            if mrt_records % 100000 == 0:

                print(
                    "MRT records scanned:",
                    mrt_records,
                    "| Events extracted:",
                    sum(event_counts.values())
                )

    total_events = sum(event_counts.values())

    report = {
        "project": "INTERNET-NERVE",
        "source": "RIPE RIS",
        "collector": "rrc00",
        "input_file": INPUT_FILE.name,
        "total_mrt_records_scanned": mrt_records,
        "bgp_update_messages": update_messages,
        "announcement_events": event_counts["ANNOUNCEMENT"],
        "withdrawal_events": event_counts["WITHDRAWAL"],
        "total_bgp_events": total_events,
        "output_file": str(OUTPUT_FILE)
    }

    with open(
        REPORT_FILE,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(report, file, indent=4)

    print("\n" + "=" * 60)
    print("BGP EVENT EXTRACTION COMPLETED")
    print("=" * 60)

    print("MRT records scanned:", mrt_records)
    print("BGP UPDATE messages:", update_messages)

    print(
        "Announcements:",
        event_counts["ANNOUNCEMENT"]
    )

    print(
        "Withdrawals:",
        event_counts["WITHDRAWAL"]
    )

    print("Total BGP events:", total_events)

    print("\nJSONL output:", OUTPUT_FILE)
    print("Report:", REPORT_FILE)


# ==================================================
# 4. MAIN
# ==================================================

if __name__ == "__main__":
    extract_events()
