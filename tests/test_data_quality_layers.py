import json
from pathlib import Path
import sys
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_quality.gx_utils import normalize_timestamp_columns
from data_quality.validate_bronze import validate_bronze_dataframe
from data_quality.validate_quarantine import (
    validate_quarantine,
    validate_quarantine_dataframe,
)
from data_quality.validate_silver import (
    SILVER_COLUMNS,
    load_silver_data,
    validate_silver_dataframe,
)
from streaming.stream_processor import NUMERIC_FEATURE_COLUMNS


def _validate(validator, dataframe, tmp_path, name):
    report_path = tmp_path / f"{name}_validation_report.csv"
    success = validator(dataframe, report_path=report_path)
    return success, pd.read_csv(report_path)


def _bronze_record(offset, event_id="same", key=None, reason=None):
    return {
        "event_id": event_id,
        "kafka_key": key,
        "raw_event": json.dumps({"event_id": event_id, "Label": "BENIGN"}),
        "topic": "nifi-network-events",
        "partition": 0,
        "offset": offset,
        "kafka_timestamp": pd.Timestamp("2026-12-01 15:14:00", tz="UTC"),
        "reject_reason": reason,
    }


def _valid_silver_dataframe():
    rows = 2
    data = {
        "event_id": ["benign-1", "ddos-1"],
        **{
            column: np.zeros(rows, dtype="float64")
            for column in NUMERIC_FEATURE_COLUMNS
        },
        "Label": ["BENIGN", "DDoS"],
        "target": np.array([0, 1], dtype="int32"),
        "source_file": ["sample.jsonl", "sample.jsonl"],
        "ingestion_timestamp": pd.to_datetime(
            ["2026-12-01 15:14:00", "2026-12-01 15:14:01"]
        ),
        "event_timestamp": pd.to_datetime(
            ["2026-12-01 15:14:00", "2026-12-01 15:14:01"]
        ),
        "processing_timestamp": pd.to_datetime(
            ["2026-12-01 15:14:02", "2026-12-01 15:14:02"]
        ),
        "kafka_key": [None, "ddos-1"],
        "topic": ["nifi-network-events", "nifi-network-events"],
        "partition": np.array([0, 0], dtype="int32"),
        "offset": np.array([1, 2], dtype="int64"),
        "kafka_timestamp": pd.to_datetime(
            ["2026-12-01 15:14:00", "2026-12-01 15:14:01"]
        ),
    }
    return pd.DataFrame(data, columns=SILVER_COLUMNS)


def _quarantine_record(reason="missing_features"):
    event_id = "rejected-1"
    return {
        "event_id": event_id,
        "kafka_key": event_id,
        "raw_event": json.dumps({"event_id": event_id}),
        "reject_reason": reason,
        "topic": "nifi-network-events",
        "partition": 0,
        "offset": 3,
        "kafka_timestamp": pd.Timestamp("2026-12-01 15:14:00"),
        "event_timestamp": pd.Timestamp("2026-12-01 15:14:00"),
        "quarantine_timestamp": pd.Timestamp("2026-12-01 15:14:01"),
    }


def test_bronze_allows_replayed_event_ids_and_records_rejections(tmp_path):
    dataframe = pd.DataFrame(
        [
            _bronze_record(1),
            _bronze_record(2, reason="missing_features"),
        ]
    )

    success, report = _validate(
        validate_bronze_dataframe,
        dataframe,
        tmp_path,
        "bronze",
    )

    assert success
    assert report["success"].all()


def test_bronze_rejects_key_mismatch_without_matching_rejection_reason(
    tmp_path,
):
    dataframe = pd.DataFrame(
        [_bronze_record(1, event_id="payload-id", key="wrong-key")]
    )

    success, report = _validate(
        validate_bronze_dataframe,
        dataframe,
        tmp_path,
        "bronze",
    )

    assert not success
    failed = report[
        report["check"] == "expect_column_values_to_be_in_set"
    ]
    assert not failed["success"].all()


def test_silver_validates_full_schema_and_semantics(tmp_path):
    success, report = _validate(
        validate_silver_dataframe,
        _valid_silver_dataframe(),
        tmp_path,
        "silver",
    )

    assert success
    assert report["success"].all()


def test_silver_rejects_empty_dataset(tmp_path):
    success, report = _validate(
        validate_silver_dataframe,
        pd.DataFrame(columns=SILVER_COLUMNS),
        tmp_path,
        "silver",
    )

    assert not success
    assert report.loc[0, "check"] == "silver_data_available"
    assert not report.loc[0, "success"]


def test_silver_rejects_missing_source_file(tmp_path):
    dataframe = _valid_silver_dataframe()
    dataframe.loc[0, "source_file"] = None

    success, report = _validate(
        validate_silver_dataframe,
        dataframe,
        tmp_path,
        "silver",
    )

    assert not success
    failed = report[
        (report["check"] == "expect_column_values_to_not_be_null")
        & (report["column"] == "source_file")
    ]
    assert len(failed) == 1
    assert not failed.iloc[0]["success"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("target", 0),
        ("event_id", "benign-1"),
        ("Flow Duration", np.inf),
    ],
)
def test_silver_rejects_inconsistent_or_invalid_values(
    tmp_path,
    field,
    value,
):
    dataframe = _valid_silver_dataframe()
    dataframe.loc[1, field] = value

    success, report = _validate(
        validate_silver_dataframe,
        dataframe,
        tmp_path,
        "silver",
    )

    assert not success
    assert not report["success"].all()


def test_quarantine_validates_reason_and_retained_event(tmp_path):
    success, report = _validate(
        validate_quarantine_dataframe,
        pd.DataFrame([_quarantine_record()]),
        tmp_path,
        "quarantine",
    )

    assert success
    assert report["success"].all()


def test_quarantine_allows_no_rejected_records(tmp_path):
    success, report = _validate(
        validate_quarantine_dataframe,
        pd.DataFrame(),
        tmp_path,
        "quarantine",
    )

    assert success
    assert report.loc[0, "check"] == "no_quarantined_records"


def test_quarantine_requires_known_rejection_reason(tmp_path):
    record = _quarantine_record(reason="unknown_reason")
    dataframe = pd.DataFrame([record])

    success, report = _validate(
        validate_quarantine_dataframe,
        dataframe,
        tmp_path,
        "quarantine",
    )

    assert not success
    assert not report["success"].all()


def test_normalize_timestamp_columns_casts_to_naive_datetime64_ns():
    frame = pd.DataFrame(
        {
            "ingestion_timestamp": pd.to_datetime(
                ["2026-12-01T15:14:00Z"], utc=True
            ),
        }
    )

    normalized = normalize_timestamp_columns(frame, ("ingestion_timestamp",))

    assert str(normalized["ingestion_timestamp"].dtype) == "datetime64[ns]"


def test_load_silver_data_supports_iceberg_source():
    with patch(
        "data_quality.validate_silver.load_iceberg_table",
        return_value=(True, _valid_silver_dataframe()),
    ) as load_table:
        result = load_silver_data(source="iceberg", table_name="soc_catalog.soc_stream.silver")

    load_table.assert_called_once_with(
        "soc_catalog.soc_stream.silver",
        columns=SILVER_COLUMNS,
    )
    assert len(result) == 2


def test_validate_quarantine_iceberg_missing_table_fails(tmp_path):
    report_path = tmp_path / "quarantine_missing_report.csv"
    with patch(
        "data_quality.validate_quarantine.load_iceberg_table",
        return_value=(False, pd.DataFrame()),
    ):
        success = validate_quarantine(
            report_path=report_path,
            source="iceberg",
            table_name="soc_catalog.soc_stream.quarantine",
        )

    assert not success
    report = pd.read_csv(report_path)
    assert report.loc[0, "check"] == "quarantine_path_exists"
