
import gzip
from pathlib import Path
import pprint
import mrtparse

PROJECT_ROOT = Path(__file__).resolve().parents[2]

MRT_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ris"
    / "updates.20261214.2010.gz"
)


def main():

    print("=" * 60)
    print("RIPE RIS: BGP MESSAGE STRUCTURE INSPECTION")
    print("=" * 60)

    inspected = 0

    with gzip.open(MRT_FILE, "rb") as file:

        for entry in mrtparse.Reader(file):

            data = entry.data

            subtype = list(data.get("subtype", {}).keys())

            if not subtype or subtype[0] not in (1, 4, 6, 7, 8, 9, 10, 11):
                continue

            message = data.get("bgp_message")

            if not isinstance(message, dict):
                continue

            message_type = list(
                message.get("type", {}).keys()
            )

            # BGP message type 2 means UPDATE.
            if not message_type or message_type[0] != 2:
                continue

            inspected += 1

            print("\nMRT RECORD:", inspected)

            print("\nTop-level fields:")
            print(list(data.keys()))

            print("\nPeer AS:")
            pprint.pp(data.get("peer_as"))

            print("\nPeer IP:")
            pprint.pp(data.get("peer_ip"))

            print("\nBGP message fields:")
            print(list(message.keys()))

            print("\nWithdrawn routes:")
            pprint.pp(message.get("withdrawn_routes", [])[:3])

            print("\nAnnounced NLRI:")
            pprint.pp(message.get("nlri", [])[:3])

            print("\nPath attributes:")

            for attribute in message.get("path_attributes", []):

                print({
                    "type": attribute.get("type"),
                    "value": attribute.get("value")
                })

            if inspected >= 3:
                break

    if inspected == 0:
        print("No BGP UPDATE messages found.")

    print("\nInspection completed.")


if __name__ == "__main__":
    main()

