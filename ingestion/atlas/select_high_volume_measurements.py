
import pandas as pd
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

INPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "samples"
    / "atlas_volume_report.csv"
)

OUTPUT_FILE = (
    PROJECT_ROOT
    / "data"
    / "samples"
    / "atlas_high_volume_ids.txt"
)


def select_measurements():

    if not INPUT_FILE.exists():
        print("Volume report not found!")
        return

    df = pd.read_csv(INPUT_FILE)

    # Keep successful measurements with at least 8,000 results.
    high_volume = df[
        (df["record_count"] >= 8000)
        & (df["status"] == "success")
    ].copy()

    high_volume = high_volume.sort_values(
        "record_count",
        ascending=False
    )

    OUTPUT_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    high_volume["measurement_id"].astype(str).to_csv(
        OUTPUT_FILE,
        index=False,
        header=False
    )

    print("\nHIGH-VOLUME MEASUREMENT REPORT")
    print("=" * 60)

    print("Measurements selected:", len(high_volume))
    print("Expected API result rows:", high_volume["record_count"].sum())

    print("\nTOP 15 MEASUREMENTS:")

    print(
        high_volume[
            ["measurement_id", "record_count"]
        ].head(15).to_string(index=False)
    )

    print("\nIDs saved to:", OUTPUT_FILE)


if __name__ == "__main__":
    select_measurements()
