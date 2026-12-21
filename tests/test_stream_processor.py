import json
import math
import sys
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.error import URLError

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from streaming.stream_processor import (
    NUMERIC_FEATURE_COLUMNS,
    InvalidEventError,
    build_event_schema,
    build_quarantine_events,
    build_silver_events,
    classify_event_records,
    configure_python,
    ensure_iceberg_table,
    ensure_minio_bucket,
    gold_aggregation_key,
    normalize_event,
    start_iceberg_append_stream,
    write_gold_batch,
)


def _valid_event(event_id="one", label="BENIGN"):
    event = {column: 0.0 for column in NUMERIC_FEATURE_COLUMNS}
    event.update(
        {
            "event_id": event_id,
            "Label": label,
            "target": 99,
            "source_file": "sample.jsonl",
            "ingestion_timestamp": "2026-12-01T14:00:00+00:00",
        }
    )
    return event


@pytest.fixture(scope="module")
def spark():
    from streaming.stream_processor import create_spark_session

    session = create_spark_session("SOC-STREAM unit tests")
    session.conf.set("spark.sql.shuffle.partitions", "1")
    yield session
    session.stop()


def test_normalize_event_rejects_missing_or_empty_event_id():
    for event_id in (None, ""):
        with pytest.raises(InvalidEventError) as error:
            normalize_event({"event_id": event_id, "Label": "BENIGN"})
        assert error.value.reason == "missing_event_id"


def test_normalize_event_compares_payload_id_with_kafka_key():
    event = normalize_event(
        {"event_id": "same", "Label": "BENIGN"},
        kafka_key="same",
    )
    assert event["event_id"] == "same"

    with pytest.raises(InvalidEventError) as error:
        normalize_event(
            {"event_id": "payload-id", "Label": "BENIGN"},
            kafka_key="different-key",
        )
    assert error.value.reason == "event_id_mismatch"


def test_normalize_event_sets_binary_target():
    benign = normalize_event({"event_id": "one", "Label": " benign "})
    attack = normalize_event({"event_id": "two", "Label": "DDoS"})

    assert benign["Label"] == "benign"
    assert benign["target"] == 0
    assert attack["target"] == 1


def test_normalize_event_rejects_missing_label():
    for label in (None, ""):
        with pytest.raises(InvalidEventError) as error:
            normalize_event({"event_id": "one", "Label": label})
        assert error.value.reason == "missing_label"


def test_normalize_event_replaces_non_finite_numbers():
    event = normalize_event(
        {
            "event_id": "three",
            "Label": "BENIGN",
            "Flow Bytes/s": math.inf,
            "Flow Packets/s": math.nan,
        }
    )

    assert event["Flow Bytes/s"] == 0.0
    assert event["Flow Packets/s"] == 0.0


def test_explicit_schema_covers_dataset_features():
    schema = build_event_schema()

    assert len(NUMERIC_FEATURE_COLUMNS) == 78
    assert set(schema.fieldNames()) == {
        "event_id",
        *NUMERIC_FEATURE_COLUMNS,
        "Label",
        "target",
        "source_file",
        "ingestion_timestamp",
        "_corrupt_record",
    }


def test_kafka_connector_version_matches_spark_runtime(spark):
    connector = spark.sparkContext.getConf().get("spark.jars.packages")

    packages = connector.split(",")

    kafka_connector = (
        "org.apache.spark:spark-sql-kafka-0-10_2.13:"
        + spark.version
    )

    iceberg_connector = (
        "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0"
    )

    hadoop_aws_connector = (
        "org.apache.hadoop:hadoop-aws:3.4.2"
    )

    assert kafka_connector in packages
    assert iceberg_connector in packages
    assert hadoop_aws_connector in packages


def test_invalid_records_are_quarantined_and_valid_events_are_normalized(
    spark, tmp_path
):
    valid_benign = _valid_event("benign-id", "BENIGN")
    valid_attack = _valid_event("attack-valid-id", "PortScan")
    conflicting_event = _valid_event("attack-conflict-id", "DDoS")
    missing_feature = _valid_event("missing-feature", "BENIGN")
    del missing_feature["Destination Port"]
    missing_id = _valid_event("missing-id", "BENIGN")
    del missing_id["event_id"]
    missing_label = _valid_event("missing-label", "BENIGN")
    del missing_label["Label"]
    invalid_timestamp = _valid_event("invalid-time", "BENIGN")
    invalid_timestamp["ingestion_timestamp"] = "not-a-timestamp"

    cases = [
        ("benign-id", json.dumps(valid_benign)),
        ("attack-valid-id", json.dumps(valid_attack)),
        ("different-key", json.dumps(conflicting_event)),
        ("malformed", "{invalid json"),
        ("missing-id", json.dumps(missing_id)),
        ("missing-feature", json.dumps(missing_feature)),
        ("missing-label", json.dumps(missing_label)),
        ("invalid-time", json.dumps(invalid_timestamp)),
    ]
    input_file = tmp_path / "records.jsonl"
    input_file.write_text(
        "".join(
            json.dumps({"kafka_key": key, "raw_event": raw}) + "\n"
            for key, raw in cases
        ),
        encoding="utf-8",
    )

    from pyspark.sql import functions as F, types as T

    envelope_schema = T.StructType(
        [
            T.StructField("kafka_key", T.StringType(), True),
            T.StructField("raw_event", T.StringType(), True),
        ]
    )
    records = (
        spark.read.schema(envelope_schema).json(str(input_file))
        .withColumn("topic", F.lit("test"))
        .withColumn("partition", F.lit(0))
        .withColumn("offset", F.monotonically_increasing_id())
        .withColumn(
            "kafka_timestamp",
            F.to_timestamp(F.lit("2026-12-01T14:00:00Z")),
        )
    )
    classified = classify_event_records(records)
    quarantine = build_quarantine_events(classified)
    rejected = {
        row.raw_event: row.reject_reason
        for row in quarantine.select("raw_event", "reject_reason").collect()
    }

    assert rejected["{invalid json"] == "malformed_json"
    assert rejected[json.dumps(conflicting_event)] == "event_id_mismatch"
    assert rejected[json.dumps(missing_id)] == "missing_event_id"
    assert rejected[json.dumps(missing_feature)] == "missing_features"
    assert rejected[json.dumps(missing_label)] == "missing_label"
    assert rejected[json.dumps(invalid_timestamp)] == "invalid_ingestion_timestamp"

    accepted = build_silver_events(classified).select(
        "event_id", "Label", "target"
    ).collect()
    assert {
        (row.event_id, row.Label, row.target) for row in accepted
    } == {
        ("benign-id", "BENIGN", 0),
        ("attack-valid-id", "PortScan", 1),
    }
    assert all(row.raw_event is not None for row in quarantine.collect())


def test_gold_aggregation_key_uses_window_and_label():
    start = datetime(2026, 12, 1, 14, 0)
    end = datetime(2026, 12, 1, 14, 1)

    assert gold_aggregation_key(start, end, "BENIGN") == (
        start,
        end,
        "BENIGN",
    )
    assert gold_aggregation_key(start, end, "ATTACK") != gold_aggregation_key(
        start, end, "BENIGN"
    )


def test_gold_batch_write_replaces_snapshot_on_retry_without_batch_metadata(
    spark, tmp_path
):
    output = str(tmp_path / "gold")
    batch = spark.sql(
        """
        SELECT
            timestamp'2026-12-01 14:00:00' AS window_start,
            timestamp'2026-12-01 14:01:00' AS window_end,
            'BENIGN' AS Label,
            3 AS event_count,
            0 AS attack_count,
            3 AS benign_count
        """
    )

    write_gold_batch(batch, 7, output)
    write_gold_batch(batch, 7, output)

    result = spark.read.parquet(output)
    assert result.columns == [
        "window_start",
        "window_end",
        "Label",
        "event_count",
        "attack_count",
        "benign_count",
    ]
    rows = result.collect()
    assert len(rows) == 1
    assert rows[0].event_count == 3
    assert rows[0].attack_count == 0
    assert rows[0].benign_count == 3


def test_gold_batch_write_uses_overwrite_for_retries():
    class RecordingWriter:
        def __init__(self):
            self.modes = []
            self.paths = []

        def mode(self, value):
            self.modes.append(value)
            return self

        def parquet(self, path):
            self.paths.append(path)

    class Batch:
        def __init__(self, writer):
            self.write = writer

    writer = RecordingWriter()
    batch = Batch(writer)

    write_gold_batch(batch, 7, "storage/gold")
    write_gold_batch(batch, 7, "storage/gold")

    assert writer.modes == ["overwrite", "overwrite"]
    assert writer.paths == ["storage/gold", "storage/gold"]


def test_configure_python_sets_pyspark_executables(monkeypatch):
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    monkeypatch.delenv("PYSPARK_DRIVER_PYTHON", raising=False)

    executable = configure_python()

    assert executable == sys.executable
    assert sys.executable == executable


def test_ensure_minio_bucket_creates_missing_bucket():
    with patch(
        "streaming.stream_processor._s3_request",
        side_effect=[404, 200],
    ) as s3_request:
        ensure_minio_bucket(
            endpoint="http://localhost:9000",
            bucket="soc-stream",
            access_key="user",
            secret_key="password",
            region="us-east-1",
        )

    assert [call.args[0] for call in s3_request.call_args_list] == ["HEAD", "PUT"]


def test_ensure_minio_bucket_reports_unreachable_minio():
    with patch(
        "streaming.stream_processor._s3_request",
        side_effect=URLError("connection refused"),
    ):
        with pytest.raises(RuntimeError, match="MinIO est inaccessible"):
            ensure_minio_bucket(
                endpoint="http://localhost:9000",
                bucket="soc-stream",
                access_key="user",
                secret_key="password",
                region="us-east-1",
            )


def test_ensure_iceberg_table_skips_when_table_exists():
    spark_mock = MagicMock()
    spark_mock.catalog.tableExists.return_value = True

    ensure_iceberg_table(spark_mock, "soc_catalog.soc_stream.bronze", build_event_schema())

    spark_mock.range.assert_not_called()
    spark_mock.createDataFrame.assert_not_called()


def test_iceberg_append_stream_can_process_available_data_and_stop():
    writer = MagicMock()
    dataframe = MagicMock()
    dataframe.writeStream = writer
    writer.queryName.return_value = writer
    writer.format.return_value = writer
    writer.outputMode.return_value = writer
    writer.option.return_value = writer
    writer.trigger.return_value = writer

    start_iceberg_append_stream(
        dataframe,
        "soc_catalog.soc_stream.bronze",
        Path("bronze_checkpoint"),
        "soc_stream_bronze",
        available_now=True,
    )

    writer.trigger.assert_called_once_with(availableNow=True)
    writer.toTable.assert_called_once_with("soc_catalog.soc_stream.bronze")
