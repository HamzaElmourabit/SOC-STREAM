from pathlib import Path
import sys

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from data_quality.validate_gold import (
    GOLD_COLUMNS,
    load_gold_data,
    validate_gold_dataframe,
)


@pytest.fixture
def valid_gold_dataframe():
    return pd.DataFrame(
        {
            "window_start": pd.to_datetime(
                ["2026-12-01 15:14:00", "2026-12-01 15:14:00"]
            ),
            "window_end": pd.to_datetime(
                ["2026-12-01 15:15:00", "2026-12-01 15:15:00"]
            ),
            "Label": ["BENIGN", "DDoS"],
            "event_count": pd.Series([69, 31], dtype="int64"),
            "attack_count": pd.Series([0, 31], dtype="int64"),
            "benign_count": pd.Series([69, 0], dtype="int64"),
        },
        columns=GOLD_COLUMNS,
    )


def _run_validation(dataframe, tmp_path):
    report_path = tmp_path / "gold_validation_report.csv"
    success = validate_gold_dataframe(dataframe, report_path=report_path)
    report = pd.read_csv(report_path)
    return success, report


def test_valid_gold_passes_and_writes_csv_report(
    valid_gold_dataframe, tmp_path
):
    success, report = _run_validation(valid_gold_dataframe, tmp_path)

    assert success
    assert report["success"].all()
    assert "expect_column_pair_values_to_be_equal" in set(report["check"])


def test_empty_gold_fails_and_writes_csv_report(tmp_path):
    success, report = _run_validation(
        pd.DataFrame(columns=GOLD_COLUMNS),
        tmp_path,
    )

    assert not success
    assert report.loc[0, "check"] == "gold_data_available"
    assert not report.loc[0, "success"]


def test_missing_schema_column_fails_validation(
    valid_gold_dataframe, tmp_path
):
    dataframe = valid_gold_dataframe.drop(columns=["benign_count"])

    success, report = _run_validation(dataframe, tmp_path)

    assert not success
    assert report.loc[0, "check"] == "expect_table_columns_to_match_ordered_list"
    assert not report.loc[0, "success"]


def test_duplicate_aggregation_key_fails_validation(
    valid_gold_dataframe, tmp_path
):
    dataframe = pd.concat(
        [valid_gold_dataframe, valid_gold_dataframe.iloc[[0]]],
        ignore_index=True,
    )

    success, report = _run_validation(dataframe, tmp_path)

    assert not success
    unique_check = report[report["check"] == "expect_compound_columns_to_be_unique"]
    assert len(unique_check) == 1
    assert not unique_check.iloc[0]["success"]


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("attack_count", -1),
        ("event_count", 70),
        ("attack_count", "not-a-number"),
    ],
)
def test_invalid_counts_fail_validation(
    valid_gold_dataframe, tmp_path, column, value
):
    dataframe = valid_gold_dataframe.copy()
    if isinstance(value, str):
        dataframe[column] = dataframe[column].astype("object")
    dataframe.loc[0, column] = value

    success, report = _run_validation(dataframe, tmp_path)

    assert not success
    assert not report["success"].all()


def test_null_aggregation_key_fails_validation(
    valid_gold_dataframe, tmp_path
):
    dataframe = valid_gold_dataframe.copy()
    dataframe.loc[0, "Label"] = None

    success, report = _run_validation(dataframe, tmp_path)

    assert not success
    null_check = report[
        (report["check"] == "expect_column_values_to_not_be_null")
        & (report["column"] == "Label")
    ]
    assert len(null_check) == 1
    assert not null_check.iloc[0]["success"]


def test_load_gold_data_reads_parquet_from_given_directory(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    rows = pd.DataFrame(
        {
            "window_start": pd.to_datetime(["2026-12-01 15:14:00"]),
            "window_end": pd.to_datetime(["2026-12-01 15:15:00"]),
            "Label": ["BENIGN"],
            "event_count": pd.Series([1], dtype="int64"),
            "attack_count": pd.Series([0], dtype="int64"),
            "benign_count": pd.Series([1], dtype="int64"),
        },
        columns=GOLD_COLUMNS,
    )
    rows.to_parquet(source / "part-00000.parquet")

    result = load_gold_data(source)

    assert len(result) == 1
    assert tuple(result.columns) == GOLD_COLUMNS
