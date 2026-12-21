import argparse
from pathlib import Path

import great_expectations as gx
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from data_quality.gx_utils import (
    load_iceberg_table,
    normalize_timestamp_columns,
    run_expectations,
    write_validation_report,
)
from streaming.stream_processor import NUMERIC_FEATURE_COLUMNS, SILVER_TABLE


PROJECT_ROOT = Path(__file__).resolve().parent.parent
SILVER_PATH = PROJECT_ROOT / "storage" / "nifi" / "silver"
REPORT_PATH = PROJECT_ROOT / "data_quality" / "reports" / "silver_validation_report.csv"

SILVER_COLUMNS = (
    "event_id",
    *NUMERIC_FEATURE_COLUMNS,
    "Label",
    "target",
    "source_file",
    "ingestion_timestamp",
    "event_timestamp",
    "processing_timestamp",
    "kafka_key",
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
)
SILVER_REQUIRED_COLUMNS = tuple(
    column for column in SILVER_COLUMNS if column != "kafka_key"
)
TIMESTAMP_COLUMNS = (
    "ingestion_timestamp",
    "event_timestamp",
    "processing_timestamp",
    "kafka_timestamp",
)


def load_silver_data(
    silver_path: Path = SILVER_PATH,
    source: str = "local",
    table_name: str = SILVER_TABLE,
) -> pd.DataFrame:
    """Load Silver Parquet or Iceberg records without modifying source data."""
    if source == "iceberg":
        exists, dataframe = load_iceberg_table(table_name, columns=SILVER_COLUMNS)
        if not exists or dataframe.empty:
            return pd.DataFrame(columns=SILVER_COLUMNS)
        return normalize_timestamp_columns(dataframe, TIMESTAMP_COLUMNS)

    frames = []
    empty_frame = None

    for file_path in sorted(silver_path.glob("*.parquet")):
        frame = pq.read_table(file_path).to_pandas()
        if empty_frame is None:
            empty_frame = frame
        if not frame.empty:
            frames.append(frame)

    if frames:
        return pd.concat(frames, ignore_index=True)
    if empty_frame is not None:
        return empty_frame
    return pd.DataFrame(columns=SILVER_COLUMNS)


def _write_empty_report(report_path: Path) -> bool:
    write_validation_report(
        [
            {
                "check": "silver_data_available",
                "column": "",
                "success": False,
                "unexpected_count": 0,
            }
        ],
        report_path,
    )
    return False


def validate_silver_dataframe(
    dataframe: pd.DataFrame,
    report_path: Path = REPORT_PATH,
) -> bool:
    """Validate the NiFi Silver schema and event-level data quality."""
    if dataframe.empty:
        return _write_empty_report(report_path)

    schema_rows, schema_success = run_expectations(
        dataframe,
        [
            gx.expectations.ExpectTableColumnsToMatchOrderedList(
                column_list=list(SILVER_COLUMNS)
            )
        ],
        suite_name="silver_schema_suite",
    )
    if not schema_success:
        write_validation_report(schema_rows, report_path)
        return False

    expectations = gx.expectations
    silver_expectations = [
        expectations.ExpectTableRowCountToBeBetween(min_value=1),
        *[
            expectations.ExpectColumnValuesToNotBeNull(column=column)
            for column in SILVER_REQUIRED_COLUMNS
        ],
        expectations.ExpectColumnValuesToBeOfType(
            column="event_id",
            type_="object",
        ),
        expectations.ExpectColumnValuesToBeOfType(
            column="Label",
            type_="object",
        ),
        expectations.ExpectColumnValuesToBeOfType(
            column="source_file",
            type_="object",
        ),
        expectations.ExpectColumnValuesToBeOfType(
            column="target",
            type_="int32",
        ),
        expectations.ExpectColumnValuesToBeOfType(
            column="topic",
            type_="object",
        ),
        expectations.ExpectColumnValuesToBeOfType(
            column="partition",
            type_="int32",
        ),
        expectations.ExpectColumnValuesToBeOfType(
            column="offset",
            type_="int64",
        ),
        *[
            expectations.ExpectColumnValuesToBeOfType(
                column=column,
                type_="float64",
            )
            for column in NUMERIC_FEATURE_COLUMNS
        ],
        *[
            expectations.ExpectColumnValuesToBeOfType(
                column=column,
                type_="datetime64[ns]",
            )
            for column in TIMESTAMP_COLUMNS
        ],
        expectations.ExpectColumnValueLengthsToBeBetween(
            column="Label",
            min_value=1,
        ),
        expectations.ExpectColumnValueLengthsToBeBetween(
            column="source_file",
            min_value=1,
        ),
        expectations.ExpectColumnValuesToBeUnique(column="event_id"),
        expectations.ExpectColumnValuesToBeInSet(
            column="target",
            value_set=[0, 1],
        ),
        expectations.ExpectColumnValuesToBeBetween(
            column="target",
            min_value=0,
            max_value=1,
        ),
        expectations.ExpectCompoundColumnsToBeUnique(
            column_list=["topic", "partition", "offset"]
        ),
    ]
    silver_rows, silver_success = run_expectations(
        dataframe,
        silver_expectations,
        suite_name="silver_quality_suite",
    )

    numeric_values = dataframe[list(NUMERIC_FEATURE_COLUMNS)].apply(
        pd.to_numeric,
        errors="coerce",
    )
    numeric_finite = np.isfinite(numeric_values.to_numpy(dtype=float)).all(
        axis=1
    )
    labels = dataframe["Label"].astype("string").str.strip().str.upper()
    expected_target = labels.ne("BENIGN").astype("Int64")
    target_values = pd.to_numeric(dataframe["target"], errors="coerce")

    derived_checks = pd.DataFrame(
        {
            "numeric_features_finite": numeric_finite,
            "target_matches_label": (
                target_values.eq(expected_target).fillna(False)
            ),
            "kafka_key_matches_event_id": [
                pd.isna(key) or key == event_id
                for key, event_id in zip(
                    dataframe["kafka_key"],
                    dataframe["event_id"],
                )
            ],
            "ingestion_matches_event_timestamp": (
                dataframe["ingestion_timestamp"]
                .eq(dataframe["event_timestamp"])
                .fillna(False)
            ),
        }
    )
    derived_expectations = [
        expectations.ExpectColumnValuesToBeInSet(
            column=column,
            value_set=[True],
        )
        for column in derived_checks.columns
    ]
    derived_rows, derived_success = run_expectations(
        derived_checks,
        derived_expectations,
        suite_name="silver_semantic_checks_suite",
    )

    write_validation_report(
        schema_rows + silver_rows + derived_rows,
        report_path,
    )
    return silver_success and derived_success


def validate_silver(
    silver_path: Path = SILVER_PATH,
    report_path: Path = REPORT_PATH,
    source: str = "local",
    table_name: str = SILVER_TABLE,
) -> bool:
    """Validate Silver Parquet or Iceberg output and save its report."""
    return validate_silver_dataframe(
        load_silver_data(silver_path, source=source, table_name=table_name),
        report_path=report_path,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate Silver layer data")
    parser.add_argument(
        "--source",
        choices=("local", "iceberg"),
        default="local",
    )
    parser.add_argument("--path", type=Path, default=SILVER_PATH)
    parser.add_argument("--table", default=SILVER_TABLE)
    parser.add_argument("--report", type=Path, default=REPORT_PATH)
    args = parser.parse_args()

    if not validate_silver(
        silver_path=args.path,
        report_path=args.report,
        source=args.source,
        table_name=args.table,
    ):
        raise SystemExit(1)
    print(f"Silver validation passed. Report: {args.report}")


if __name__ == "__main__":
    main()
