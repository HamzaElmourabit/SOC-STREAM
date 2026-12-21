import argparse
import json
from pathlib import Path

import great_expectations as gx
import pandas as pd
import pyarrow.parquet as pq

from data_quality.gx_utils import (
    load_iceberg_table,
    run_expectations,
    write_validation_report,
)
from streaming.stream_processor import QUARANTINE_TABLE


PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUARANTINE_PATH = PROJECT_ROOT / "storage" / "nifi" / "quarantine"
REPORT_PATH = (
    PROJECT_ROOT
    / "data_quality"
    / "reports"
    / "quarantine_validation_report.csv"
)

QUARANTINE_COLUMNS = (
    "event_id",
    "kafka_key",
    "raw_event",
    "reject_reason",
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
    "event_timestamp",
    "quarantine_timestamp",
)
REJECTION_REASONS = {
    "malformed_json",
    "missing_event_id",
    "event_id_mismatch",
    "missing_label",
    "invalid_ingestion_timestamp",
    "missing_features",
}
NO_EVENT_ID_REASONS = {"malformed_json", "missing_event_id"}
NO_EVENT_TIMESTAMP_REASONS = {
    "malformed_json",
    "invalid_ingestion_timestamp",
}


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


def load_quarantine_data(
    quarantine_path: Path = QUARANTINE_PATH,
) -> pd.DataFrame:
    """Load Quarantine Parquet files without modifying the source data."""
    frames = []
    empty_frame = None

    for file_path in sorted(quarantine_path.glob("*.parquet")):
        frame = pq.read_table(file_path).to_pandas()
        if empty_frame is None:
            empty_frame = frame
        if not frame.empty:
            frames.append(frame)

    if frames:
        return pd.concat(frames, ignore_index=True)
    if empty_frame is not None:
        return empty_frame
    return pd.DataFrame(columns=QUARANTINE_COLUMNS)


def _write_missing_path_report(report_path: Path) -> bool:
    write_validation_report(
        [
            {
                "check": "quarantine_path_exists",
                "column": "",
                "success": False,
                "unexpected_count": 1,
            }
        ],
        report_path,
    )
    return False


def validate_quarantine_dataframe(
    dataframe: pd.DataFrame,
    report_path: Path = REPORT_PATH,
) -> bool:
    """Validate rejection reasons and retained Kafka event metadata."""
    if dataframe.empty:
        write_validation_report(
            [
                {
                    "check": "no_quarantined_records",
                    "column": "",
                    "success": True,
                    "unexpected_count": 0,
                }
            ],
            report_path,
        )
        return True

    expectations = gx.expectations
    schema_rows, schema_success = run_expectations(
        dataframe,
        [
            expectations.ExpectTableColumnsToMatchOrderedList(
                column_list=list(QUARANTINE_COLUMNS)
            )
        ],
        suite_name="quarantine_schema_suite",
    )
    if not schema_success:
        write_validation_report(schema_rows, report_path)
        return False

    metadata_expectations = [
        *[
            expectations.ExpectColumnValuesToNotBeNull(column=column)
            for column in (
                "reject_reason",
                "topic",
                "partition",
                "offset",
                "kafka_timestamp",
                "quarantine_timestamp",
            )
        ],
        expectations.ExpectColumnValueLengthsToBeBetween(
            column="reject_reason",
            min_value=1,
        ),
        expectations.ExpectColumnValueLengthsToBeBetween(
            column="topic",
            min_value=1,
        ),
        expectations.ExpectColumnValuesToBeBetween(
            column="partition",
            min_value=0,
        ),
        expectations.ExpectColumnValuesToBeBetween(
            column="offset",
            min_value=0,
        ),
        expectations.ExpectCompoundColumnsToBeUnique(
            column_list=["topic", "partition", "offset"]
        ),
    ]
    metadata_rows, metadata_success = run_expectations(
        dataframe,
        metadata_expectations,
        suite_name="quarantine_metadata_suite",
    )

    event_integrity = pd.DataFrame(
        {
            "rejection_reason_known": [
                _reason(reason) in REJECTION_REASONS
                for reason in dataframe["reject_reason"]
            ],
            "event_id_present_or_reason_allows_missing": [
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
            "event_timestamp_present_or_reason_allows_missing": [
                _is_present(timestamp)
                or _reason(reason) in NO_EVENT_TIMESTAMP_REASONS
                for timestamp, reason in zip(
                    dataframe["event_timestamp"],
                    dataframe["reject_reason"],
                )
            ],
            "kafka_key_matches_rejection_reason": [
                (
                    _reason(reason) == "event_id_mismatch"
                    and _is_present(key)
                    and _is_present(event_id)
                    and key != event_id
                )
                or (
                    _reason(reason) != "event_id_mismatch"
                    and (
                        not _is_present(key)
                        or (
                            _is_present(event_id)
                            and key == event_id
                        )
                    )
                )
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
        suite_name="quarantine_event_integrity_suite",
    )

    write_validation_report(
        schema_rows + metadata_rows + integrity_rows,
        report_path,
    )
    return metadata_success and integrity_success


def validate_quarantine(
    quarantine_path: Path = QUARANTINE_PATH,
    report_path: Path = REPORT_PATH,
    source: str = "local",
    table_name: str = QUARANTINE_TABLE,
) -> bool:
    """Validate Quarantine Parquet or Iceberg data and write a CSV report."""
    if source == "iceberg":
        exists, dataframe = load_iceberg_table(
            table_name,
            columns=QUARANTINE_COLUMNS,
        )
        if not exists:
            return _write_missing_path_report(report_path)
        return validate_quarantine_dataframe(
            dataframe,
            report_path=report_path,
        )

    if not quarantine_path.exists():
        return _write_missing_path_report(report_path)
    return validate_quarantine_dataframe(
        load_quarantine_data(quarantine_path),
        report_path=report_path,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Validate Quarantine layer data")
    parser.add_argument(
        "--source",
        choices=("local", "iceberg"),
        default="local",
    )
    parser.add_argument("--path", type=Path, default=QUARANTINE_PATH)
    parser.add_argument("--table", default=QUARANTINE_TABLE)
    parser.add_argument("--report", type=Path, default=REPORT_PATH)
    args = parser.parse_args()

    if not validate_quarantine(
        quarantine_path=args.path,
        report_path=args.report,
        source=args.source,
        table_name=args.table,
    ):
        raise SystemExit(1)
    print(f"Quarantine validation passed. Report: {args.report}")


if __name__ == "__main__":
    main()
