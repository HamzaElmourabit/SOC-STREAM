import argparse
from pathlib import Path

import great_expectations as gx
import pandas as pd
import pyarrow.parquet as pq

from data_quality.gx_utils import (
    load_iceberg_table,
    normalize_timestamp_columns,
    run_expectations,
    write_validation_report,
)
from streaming.stream_processor import GOLD_TABLE


PROJECT_ROOT = Path(__file__).resolve().parent.parent
GOLD_PATH = PROJECT_ROOT / "storage" / "nifi" / "gold"
REPORT_PATH = PROJECT_ROOT / "data_quality" / "reports" / "gold_validation_report.csv"

GOLD_COLUMNS = (
    "window_start",
    "window_end",
    "Label",
    "event_count",
    "attack_count",
    "benign_count",
)
AGGREGATION_KEY_COLUMNS = ("window_start", "window_end", "Label")
COUNT_COLUMNS = ("event_count", "attack_count", "benign_count")


def load_gold_data(
    gold_path: Path = GOLD_PATH,
    source: str = "local",
    table_name: str = GOLD_TABLE,
) -> pd.DataFrame:
    """Load Gold Parquet or Iceberg records without modifying source data."""
    if source == "iceberg":
        exists, dataframe = load_iceberg_table(table_name, columns=GOLD_COLUMNS)
        if not exists or dataframe.empty:
            return pd.DataFrame(columns=GOLD_COLUMNS)
        return normalize_timestamp_columns(dataframe, ("window_start", "window_end"))

    frames = []
    empty_frame = None

    for file_path in sorted(gold_path.glob("*.parquet")):
        frame = pq.read_table(file_path).to_pandas()
        if empty_frame is None:
            empty_frame = frame
        if not frame.empty:
            frames.append(frame)

    if frames:
        return pd.concat(frames, ignore_index=True)
    if empty_frame is not None:
        return empty_frame
    return pd.DataFrame(columns=GOLD_COLUMNS)


def validate_gold_dataframe(
    dataframe: pd.DataFrame,
    report_path: Path = REPORT_PATH,
) -> bool:
    """Validate Gold schema, keys, counts, and write a CSV report."""
    if dataframe.empty:
        write_validation_report(
            [
                {
                    "check": "gold_data_available",
                    "column": "",
                    "success": False,
                    "unexpected_count": 0,
                }
            ],
            report_path,
        )
        return False

    schema_rows, schema_success = run_expectations(
        dataframe,
        [
            gx.expectations.ExpectTableColumnsToMatchOrderedList(
                column_list=list(GOLD_COLUMNS)
            )
        ],
        suite_name="gold_schema_suite",
    )
    if not schema_success:
        write_validation_report(schema_rows, report_path)
        return False

    expectations = gx.expectations
    gold_expectations = [
        expectations.ExpectTableRowCountToBeBetween(min_value=1),
        *[
            expectations.ExpectColumnValuesToNotBeNull(column=column)
            for column in GOLD_COLUMNS
        ],
        expectations.ExpectColumnValuesToBeOfType(
            column="window_start",
            type_="datetime64[ns]",
        ),
        expectations.ExpectColumnValuesToBeOfType(
            column="window_end",
            type_="datetime64[ns]",
        ),
        expectations.ExpectColumnValuesToBeOfType(
            column="Label",
            type_="object",
        ),
        *[
            expectations.ExpectColumnValuesToBeOfType(
                column=column,
                type_="int64",
            )
            for column in COUNT_COLUMNS
        ],
        expectations.ExpectColumnValueLengthsToBeBetween(
            column="Label",
            min_value=1,
        ),
        expectations.ExpectCompoundColumnsToBeUnique(
            column_list=list(AGGREGATION_KEY_COLUMNS)
        ),
        *[
            expectations.ExpectColumnValuesToBeBetween(
                column=column,
                min_value=0,
            )
            for column in COUNT_COLUMNS
        ],
    ]
    gold_rows, gold_success = run_expectations(
        dataframe,
        gold_expectations,
        suite_name="gold_quality_suite",
    )

    count_dataframe = pd.DataFrame(
        {
            "event_count": dataframe["event_count"],
            "computed_count": (
                pd.to_numeric(dataframe["attack_count"], errors="coerce")
                + pd.to_numeric(dataframe["benign_count"], errors="coerce")
            ),
        }
    )
    count_rows, count_success = run_expectations(
        count_dataframe,
        [
            expectations.ExpectColumnPairValuesToBeEqual(
                column_A="event_count",
                column_B="computed_count",
            )
        ],
        suite_name="gold_count_consistency_suite",
    )

    write_validation_report(schema_rows + gold_rows + count_rows, report_path)
    return gold_success and count_success


def validate_gold(
    gold_path: Path = GOLD_PATH,
    report_path: Path = REPORT_PATH,
    source: str = "local",
    table_name: str = GOLD_TABLE,
) -> bool:
    """Validate Gold Parquet or Iceberg output and save its report."""
    return validate_gold_dataframe(
        load_gold_data(gold_path, source=source, table_name=table_name),
        report_path=report_path,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate Gold layer data")
    parser.add_argument(
        "--source",
        choices=("local", "iceberg"),
        default="local",
    )
    parser.add_argument("--path", type=Path, default=GOLD_PATH)
    parser.add_argument("--table", default=GOLD_TABLE)
    parser.add_argument("--report", type=Path, default=REPORT_PATH)
    args = parser.parse_args()

    if not validate_gold(
        gold_path=args.path,
        report_path=args.report,
        source=args.source,
        table_name=args.table,
    ):
        raise SystemExit(1)
    print(f"Gold validation passed. Report: {args.report}")


if __name__ == "__main__":
    main()
