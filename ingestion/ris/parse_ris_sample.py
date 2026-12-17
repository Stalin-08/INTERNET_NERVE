
import gzip
import json
from pathlib import Path
from collections import Counter

import mrtparse


PROJECT_ROOT = Path(__file__).resolve().parents[2]

MRT_FILE = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "ris"
    / "updates.20261214.2010.gz"
)

REPORT_DIR = PROJECT_ROOT / "data" / "samples"
REPORT_DIR.mkdir(parents=True, exist_ok=True)

REPORT_FILE = REPORT_DIR / "ris_sample_report.json"


def main():

    print("=" * 60)
    print("INTERNET-NERVE: RIPE RIS MRT PARSER")
    print("=" * 60)

    if not MRT_FILE.exists():
        raise FileNotFoundError(MRT_FILE)

    print("\nInput file:", MRT_FILE.name)

    total_mrt_records = 0
    record_types = Counter()
    subtypes = Counter()
    parse_errors = 0

    print("\nReading compressed MRT records...")

    with gzip.open(MRT_FILE, "rb") as file:

        for entry in mrtparse.Reader(file):

            total_mrt_records += 1

            data = entry.data

            mrt_type = data.get("type")
            subtype = data.get("subtype")

            record_types[str(mrt_type)] += 1
            subtypes[str(subtype)] += 1

            if total_mrt_records % 100000 == 0:
                print(
                    "MRT records processed:",
                    total_mrt_records
                )

    report = {
        "source": "RIPE RIS",
        "collector": "rrc00",
        "filename": MRT_FILE.name,
        "compressed_size_bytes": MRT_FILE.stat().st_size,
        "total_mrt_records": total_mrt_records,
        "record_types": dict(record_types),
        "subtypes": dict(subtypes),
        "parse_errors": parse_errors
    }

    with open(
        REPORT_FILE,
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(report, file, indent=4)

    print("\n" + "=" * 60)
    print("MRT PARSING COMPLETED")
    print("=" * 60)

    print("Total MRT records:", total_mrt_records)

    print("\nMRT record types:")

    for name, value in record_types.items():
        print(name, ":", value)

    print("\nMRT subtypes:")

    for name, value in subtypes.items():
        print(name, ":", value)

    print("\nReport saved:", REPORT_FILE)

    print(
        "\nNote: MRT record count is not necessarily "
        "the same as individual BGP announcement/withdrawal count."
    )


if __name__ == "__main__":
    main()
