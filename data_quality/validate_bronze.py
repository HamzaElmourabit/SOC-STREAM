import argparse
import json
from pathlib import Path

import great_expectations as gx
import pandas as pd

from data_quality.gx_utils import (
    load_iceberg_table,
    run_expectations,
    write_validation_report,
)
from streaming.stream_processor import BRONZE_TABLE


PROJECT_ROOT = Path(__file__).resolve().parent.parent
BRONZE_PATH = PROJECT_ROOT / "storage" / "nifi" / "bronze"
REPORT_PATH = PROJECT_ROOT / "data_quality" / "reports" / "bronze_validation_report.csv"

BRONZE_REQUIRED_COLUMNS = (
    "event_id",
    "raw_event",
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
)
OPTIONAL_COLUMNS = ("kafka_key", "reject_reason")
REJECTION_REASONS = {
    "malformed_json",
    "missing_event_id",
    "event_id_mismatch",
    "missing_label",
    "invalid_ingestion_timestamp",
    "missing_features",
}
NO_EVENT_ID_REASONS = {"malformed_json", "missing_event_id"}


def _is_present(value) -> bool:
    if value is None or pd.isna(value):
        return False
    return bool(str(value).strip())


def _reason(value) -> str | None:
    return str(value) if _is_present(value) else None


def _raw_event_is_consistent(raw_event, reject_reason) -> bool:
    reject_reason = _reason(reject_reason)
    if not _is_present(raw_event):
        return reject_reason == "malformed_json"
    try:
        json.loads(str(raw_event))
    except (TypeError, ValueError):
        return reject_reason == "malformed_json"
    return reject_reason != "malformed_json"


def _key_is_consistent(key, event_id, reject_reason) -> bool:
    reject_reason = _reason(reject_reason)
    if reject_reason == "event_id_mismatch":
        return (
            _is_present(key)
            and _is_present(event_id)
            and key != event_id
        )
    if not _is_present(key):
        return True
    if not _is_present(event_id):
        return reject_reason in NO_EVENT_ID_REASONS
    return key == event_id


def _normalize_bronze_dataframe(dataframe: pd.DataFrame) -> pd.DataFrame:
    for column in OPTIONAL_COLUMNS:
        if column not in dataframe:
            dataframe[column] = pd.NA
    for column in ("partition", "offset"):
        if column in dataframe:
            dataframe[column] = pd.to_numeric(
                dataframe[column],
                errors="coerce",
            )
    if "kafka_timestamp" in dataframe:
        dataframe["kafka_timestamp"] = pd.to_datetime(
            dataframe["kafka_timestamp"],
            errors="coerce",
            utc=True,
        )
    return dataframe


def load_bronze_data(
    bronze_path: Path = BRONZE_PATH,
    source: str = "local",
    table_name: str = BRONZE_TABLE,
) -> pd.DataFrame:
    """Load Bronze JSON or Iceberg records without altering raw payloads."""
    if source == "iceberg":
        _, dataframe = load_iceberg_table(table_name)
        return _normalize_bronze_dataframe(dataframe)

    records = []
    for file_path in sorted(bronze_path.glob("*.json")):
        with file_path.open("r", encoding="utf-8") as source_file:
            for line_number, line in enumerate(source_file, start=1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as error:
                    raise ValueError(
                        f"Invalid Bronze JSON at {file_path}:{line_number}"
                    ) from error
                if not isinstance(record, dict):
                    raise ValueError(
                        f"Bronze record must be a JSON object at "
                        f"{file_path}:{line_number}"
                    )
                records.append(record)

    return _normalize_bronze_dataframe(pd.DataFrame(records))


def _write_empty_report(report_path: Path) -> bool:
    write_validation_report(
        [
            {
                "check": "bronze_data_available",
                "column": "",
                "success": False,
                "unexpected_count": 0,
            }
        ],
        report_path,
    )
    return False


def validate_bronze_dataframe(
    dataframe: pd.DataFrame,
    report_path: Path = REPORT_PATH,
) -> bool:
    """Validate Bronze audit metadata while allowing repeated event IDs."""
    if dataframe.empty:
        return _write_empty_report(report_path)

    expectations = gx.expectations
    schema_rows, schema_success = run_expectations(
        dataframe,
        [
            expectations.ExpectTableColumnsToMatchSet(
                column_set=list(BRONZE_REQUIRED_COLUMNS),
                exact_match=False,
            )
        ],
        suite_name="bronze_schema_suite",
    )
    if not schema_success:
        write_validation_report(schema_rows, report_path)
        return False

    metadata_expectations = [
        expectations.ExpectTableRowCountToBeBetween(min_value=1),
        *[
            expectations.ExpectColumnValuesToNotBeNull(column=column)
            for column in ("topic", "partition", "offset", "kafka_timestamp")
        ],
        expectations.ExpectColumnValueLengthsToBeBetween(
            column="topic",
            min_value=1,
        ),
        *[
            expectations.ExpectColumnValuesToBeBetween(
                column=column,
                min_value=0,
            )
            for column in ("partition", "offset")
        ],
        expectations.ExpectCompoundColumnsToBeUnique(
            column_list=["topic", "partition", "offset"]
        ),
    ]
    metadata_rows, metadata_success = run_expectations(
        dataframe,
        metadata_expectations,
        suite_name="bronze_metadata_suite",
    )

    event_integrity = pd.DataFrame(
        {
            "event_id_present_or_rejected": [
                _is_present(event_id) or _reason(reason) in NO_EVENT_ID_REASONS
                for event_id, reason in zip(
                    dataframe["event_id"],
                    dataframe["reject_reason"],
                )
            ],
            "raw_event_preserved_or_marked_malformed": [
                _raw_event_is_consistent(raw_event, reason)
                for raw_event, reason in zip(
                    dataframe["raw_event"],
                    dataframe["reject_reason"],
                )
            ],
            "rejection_reason_known": [
                _reason(reason) is None or _reason(reason) in REJECTION_REASONS
                for reason in dataframe["reject_reason"]
            ],
            "kafka_key_matches_or_is_rejected": [
                _key_is_consistent(key, event_id, reason)
                for key, event_id, reason in zip(
                    dataframe["kafka_key"],
                    dataframe["event_id"],
                    dataframe["reject_reason"],
                )
            ],
        }
    )
    integrity_expectations = [
        expectations.ExpectColumnValuesToBeInSet(
            column=column,
            value_set=[True],
        )
        for column in event_integrity.columns
    ]
    integrity_rows, integrity_success = run_expectations(
        event_integrity,
        integrity_expectations,
        suite_name="bronze_event_integrity_suite",
    )

    write_validation_report(
        schema_rows + metadata_rows + integrity_rows,
        report_path,
    )
    return metadata_success and integrity_success


def validate_bronze(
    bronze_path: Path = BRONZE_PATH,
    report_path: Path = REPORT_PATH,
    source: str = "local",
    table_name: str = BRONZE_TABLE,
) -> bool:
    """Validate Bronze JSON or Iceberg data and write a CSV report."""
    return validate_bronze_dataframe(
        load_bronze_data(bronze_path, source=source, table_name=table_name),
        report_path=report_path,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate Bronze layer data")
    parser.add_argument(
        "--source",
        choices=("local", "iceberg"),
        default="local",
    )
    parser.add_argument("--path", type=Path, default=BRONZE_PATH)
    parser.add_argument("--table", default=BRONZE_TABLE)
    parser.add_argument("--report", type=Path, default=REPORT_PATH)
    args = parser.parse_args()

    if not validate_bronze(
        bronze_path=args.path,
        report_path=args.report,
        source=args.source,
        table_name=args.table,
    ):
        raise SystemExit(1)
    print(f"Bronze validation passed. Report: {args.report}")


if __name__ == "__main__":
    main()
