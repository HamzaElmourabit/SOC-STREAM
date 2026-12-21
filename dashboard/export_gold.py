"""Export the small Gold aggregate table for the read-only Streamlit UI."""

from __future__ import annotations

import os
from pathlib import Path

from data_quality.gx_utils import load_iceberg_table
from streaming.stream_processor import GOLD_TABLE


PROJECT_ROOT = Path(__file__).resolve().parents[1]
OUTPUT_PATH = Path(
    os.getenv("SOC_DASHBOARD_DATA", str(PROJECT_ROOT / "dashboard" / "data" / "gold_summary.csv"))
)


def export_gold_snapshot() -> Path:
    exists, dataframe = load_iceberg_table(GOLD_TABLE)
    if not exists or dataframe.empty:
        raise RuntimeError(f"Gold Iceberg table is empty or missing: {GOLD_TABLE}")

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = OUTPUT_PATH.with_suffix(OUTPUT_PATH.suffix + ".tmp")
    dataframe.sort_values(["window_start", "Label"]).to_csv(temporary_path, index=False)
    temporary_path.replace(OUTPUT_PATH)
    return OUTPUT_PATH


if __name__ == "__main__":
    print(f"Gold dashboard snapshot exported to {export_gold_snapshot()}")
