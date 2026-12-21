import json

import pyarrow as pa
import pytest

from data_quality.backfill_silver_source_file import (
    build_source_file_map,
    enrich_silver_table,
)


def test_build_source_file_map_uses_prepared_jsonl_filenames(tmp_path):
    source_path = tmp_path / "samples"
    source_path.mkdir()
    (source_path / "Monday.jsonl").write_text(
        "\n".join(
            [
                json.dumps({"event_id": "Monday_0"}),
                json.dumps({"event_id": "Monday_1"}),
            ]
        ),
        encoding="utf-8",
    )

    assert build_source_file_map(source_path) == {
        "Monday_0": "Monday.jsonl",
        "Monday_1": "Monday.jsonl",
    }


def test_build_source_file_map_rejects_ambiguous_event_ids(tmp_path):
    source_path = tmp_path / "samples"
    source_path.mkdir()
    (source_path / "Monday.jsonl").write_text(
        json.dumps({"event_id": "shared-id"}),
        encoding="utf-8",
    )
    (source_path / "Tuesday.jsonl").write_text(
        json.dumps({"event_id": "shared-id"}),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="multiple JSONL files"):
        build_source_file_map(source_path)


def test_build_source_file_map_rejects_duplicate_ids_within_one_file(
    tmp_path,
):
    source_path = tmp_path / "samples"
    source_path.mkdir()
    (source_path / "Monday.jsonl").write_text(
        "\n".join(
            [
                json.dumps({"event_id": "duplicate"}),
                json.dumps({"event_id": "duplicate"}),
            ]
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Duplicate event_id"):
        build_source_file_map(source_path)


def test_enrich_silver_table_fills_only_source_file_and_preserves_rows():
    original = pa.table(
        {
            "event_id": ["Monday_0", "Tuesday_0"],
            "source_file": [None, "Tuesday.jsonl"],
            "Label": ["BENIGN", "DDoS"],
            "target": [0, 1],
        }
    )

    corrected, filled_count = enrich_silver_table(
        original,
        {
            "Monday_0": "Monday.jsonl",
            "Tuesday_0": "Tuesday.jsonl",
        },
    )

    assert filled_count == 1
    assert corrected.column("source_file").to_pylist() == [
        "Monday.jsonl",
        "Tuesday.jsonl",
    ]
    assert original.select(["event_id", "Label", "target"]).equals(
        corrected.select(["event_id", "Label", "target"])
    )


def test_enrich_silver_table_rejects_unmapped_or_conflicting_rows():
    missing_event = pa.table(
        {
            "event_id": ["unknown"],
            "source_file": pa.array([None], type=pa.string()),
        }
    )
    with pytest.raises(ValueError, match="no prepared JSONL match"):
        enrich_silver_table(missing_event, {})

    conflicting_event = pa.table(
        {"event_id": ["Monday_0"], "source_file": ["Tuesday.jsonl"]}
    )
    with pytest.raises(ValueError, match="conflicts"):
        enrich_silver_table(
            conflicting_event,
            {"Monday_0": "Monday.jsonl"},
        )
