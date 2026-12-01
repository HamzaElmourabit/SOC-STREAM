import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from streaming.stream_processor import normalize_event


def test_normalize_event_creates_binary_target():
    benign = normalize_event({"event_id": "one", "Label": "BENIGN"})
    attack = normalize_event({"event_id": "two", "Label": "DDoS"})

    assert benign["target"] == 0
    assert attack["target"] == 1


def test_normalize_event_rejects_missing_event_id():
    try:
        normalize_event({"Label": "BENIGN"})
    except ValueError as error:
        assert "event_id" in str(error)
    else:
        raise AssertionError("Missing event_id should raise ValueError")


def test_normalize_event_replaces_non_finite_numbers():
    event = normalize_event(
        {"event_id": "three", "Label": "BENIGN", "Flow Bytes/s": math.inf}
    )

    assert event["Flow Bytes/s"] == 0.0
