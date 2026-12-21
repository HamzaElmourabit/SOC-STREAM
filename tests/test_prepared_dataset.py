import json
from pathlib import Path

import pytest


def test_prepared_dataset_labels():
    files = list(Path("data/samples").glob("*.jsonl"))
    if not files:
        pytest.skip("CIC-IDS2017 JSONL files are local and not versioned")

    assert len(files) == 8, f"Expected 8 files, found {len(files)}"
    total = 0

    for file in files:
        count = 0
        with file.open(encoding="utf-8") as source:
            for line in source:
                event = json.loads(line)
                assert "event_id" in event
                assert "Label" in event
                assert "target" in event
                assert event["target"] in [0, 1]
                expected = 0 if event["Label"] == "BENIGN" else 1
                assert event["target"] == expected
                count += 1
        total += count

    assert total > 0
