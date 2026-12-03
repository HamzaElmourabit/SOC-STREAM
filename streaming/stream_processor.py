from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
from typing import Iterable

from dotenv import load_dotenv


ROOT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(ROOT_DIR / ".env")

WATERMARK_DELAY = "10 minutes"
GOLD_WINDOW = "1 minute"

NUMERIC_FEATURE_COLUMNS = (
    "ACK Flag Count",
    "act_data_pkt_fwd",
    "Active Max",
    "Active Mean",
    "Active Min",
    "Active Std",
    "Average Packet Size",
    "Avg Bwd Segment Size",
    "Avg Fwd Segment Size",
    "Bwd Avg Bulk Rate",
    "Bwd Avg Bytes/Bulk",
    "Bwd Avg Packets/Bulk",
    "Bwd Header Length",
    "Bwd IAT Max",
    "Bwd IAT Mean",
    "Bwd IAT Min",
    "Bwd IAT Std",
    "Bwd IAT Total",
    "Bwd Packet Length Max",
    "Bwd Packet Length Mean",
    "Bwd Packet Length Min",
    "Bwd Packet Length Std",
    "Bwd Packets/s",
    "Bwd PSH Flags",
    "Bwd URG Flags",
    "CWE Flag Count",
    "Destination Port",
    "Down/Up Ratio",
    "ECE Flag Count",
    "FIN Flag Count",
    "Flow Bytes/s",
    "Flow Duration",
    "Flow IAT Max",
    "Flow IAT Mean",
    "Flow IAT Min",
    "Flow IAT Std",
    "Flow Packets/s",
    "Fwd Avg Bulk Rate",
    "Fwd Avg Bytes/Bulk",
    "Fwd Avg Packets/Bulk",
    "Fwd Header Length",
    "Fwd Header Length.1",
    "Fwd IAT Max",
    "Fwd IAT Mean",
    "Fwd IAT Min",
    "Fwd IAT Std",
    "Fwd IAT Total",
    "Fwd Packet Length Max",
    "Fwd Packet Length Mean",
    "Fwd Packet Length Min",
    "Fwd Packet Length Std",
    "Fwd Packets/s",
    "Fwd PSH Flags",
    "Fwd URG Flags",
    "Idle Max",
    "Idle Mean",
    "Idle Min",
    "Idle Std",
    "Init_Win_bytes_backward",
    "Init_Win_bytes_forward",
    "Max Packet Length",
    "min_seg_size_forward",
    "Min Packet Length",
    "Packet Length Mean",
    "Packet Length Std",
    "Packet Length Variance",
    "PSH Flag Count",
    "RST Flag Count",
    "Subflow Bwd Bytes",
    "Subflow Bwd Packets",
    "Subflow Fwd Bytes",
    "Subflow Fwd Packets",
    "SYN Flag Count",
    "Total Backward Packets",
    "Total Fwd Packets",
    "Total Length of Bwd Packets",
    "Total Length of Fwd Packets",
    "URG Flag Count",
)

GOLD_AGGREGATION_KEY_COLUMNS = ("window_start", "window_end", "Label")


class InvalidEventError(ValueError):
    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def normalize_event(raw_event: dict, kafka_key: str | None = None) -> dict:
    """Validate identifiers and labels, then normalize model values."""
    if not isinstance(raw_event, dict):
        raise InvalidEventError("invalid_json_object")

    event = dict(raw_event)
    event_id = event.get("event_id")
    if event_id is None or not str(event_id).strip():
        raise InvalidEventError("missing_event_id")

    event_id = str(event_id).strip()
    if kafka_key is not None and kafka_key != event_id:
        raise InvalidEventError("event_id_mismatch")
    event["event_id"] = event_id

    raw_label = event.get("Label")
    if raw_label is None:
        raise InvalidEventError("missing_label")
    label = str(raw_label).strip()
    if not label:
        raise InvalidEventError("missing_label")
    event["Label"] = label
    event["target"] = 0 if label.upper() == "BENIGN" else 1

    for key, value in event.items():
        if (
            isinstance(value, float)
            and not math.isfinite(value)
        ):
            event[key] = 0.0

    return event


def iter_json_events(directory: Path) -> Iterable[dict]:
    for file in sorted(directory.glob("*.jsonl")):
        with file.open("r", encoding="utf-8") as source:
            for line in source:
                if line.strip():
                    event = normalize_event(json.loads(line))
                    event["source_file"] = file.name
                    yield event


def configure_java() -> str:
    """Select an installed JDK 17 before PySpark starts the JVM."""
    configured_home = os.getenv("JAVA_HOME")
    candidates = []

    if configured_home:
        candidates.append(Path(configured_home))

    adoptium = Path(os.environ.get("ProgramFiles", "C:\\Program Files")) / "Eclipse Adoptium"
    if adoptium.exists():
        candidates.extend(sorted(adoptium.glob("jdk-17*"), reverse=True))

    for candidate in candidates:
        java_executable = candidate / "bin" / "java.exe"
        if java_executable.is_file():
            os.environ["JAVA_HOME"] = str(candidate)
            os.environ["PATH"] = f"{candidate / 'bin'};{os.environ.get('PATH', '')}"
            return str(java_executable)

    raise RuntimeError(
        "Java 17 requis pour Spark. Installez-le avec : "
        "winget install --id EclipseAdoptium.Temurin.17.JDK --exact"
    )


def configure_hadoop() -> Path:
    """Configure Hadoop binaries required by Spark on Windows."""
    hadoop_home = Path(os.getenv("HADOOP_HOME", "C:\\hadoop"))
    winutils = hadoop_home / "bin" / "winutils.exe"

    if not winutils.is_file():
        raise RuntimeError(
            "winutils.exe est absent. Installez Hadoop pour Windows dans C:\\hadoop."
        )

    os.environ["HADOOP_HOME"] = str(hadoop_home)
    os.environ["hadoop.home.dir"] = str(hadoop_home)
    os.environ["PATH"] = f"{hadoop_home / 'bin'};{os.environ.get('PATH', '')}"
    return hadoop_home


def create_spark_session(app_name: str):
    configure_java()
    configure_hadoop()
    from pyspark import __version__ as spark_version
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.jars.packages",
            f"org.apache.spark:spark-sql-kafka-0-10_2.13:{spark_version}",
        )
        .getOrCreate()
    )


def build_event_schema():
    from pyspark.sql.types import (
        DoubleType,
        StringType,
        StructField,
        StructType,
    )

    fields = [
        StructField("event_id", StringType(), True),
        *[
            StructField(column, DoubleType(), True)
            for column in NUMERIC_FEATURE_COLUMNS
        ],
        StructField("Label", StringType(), True),
        StructField("target", DoubleType(), True),
        StructField("source_file", StringType(), True),
        StructField("ingestion_timestamp", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
    return StructType(fields)


def build_silver_schema():
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    fields = [
        StructField("event_id", StringType(), True),
        *[
            StructField(column, DoubleType(), True)
            for column in NUMERIC_FEATURE_COLUMNS
        ],
        StructField("Label", StringType(), True),
        StructField("target", IntegerType(), True),
        StructField("source_file", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("processing_timestamp", TimestampType(), True),
        StructField("kafka_key", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", IntegerType(), True),
        StructField("offset", LongType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
    ]
    return StructType(fields)


def classify_event_records(records):
    """Parse Kafka records and attach a deterministic rejection reason."""
    from pyspark.sql import functions as F

    parsed = records.withColumn(
        "_event",
        F.from_json(
            F.col("raw_event"),
            build_event_schema(),
            {"columnNameOfCorruptRecord": "_corrupt_record"},
        ),
    )
    payload_event_id = F.trim(F.col("_event").getField("event_id"))
    payload_label = F.trim(F.col("_event").getField("Label"))
    event_timestamp = F.try_to_timestamp(
        F.col("_event").getField("ingestion_timestamp")
    )

    missing_features = F.lit(False)
    for column in NUMERIC_FEATURE_COLUMNS:
        missing_features = (
            missing_features | F.col("_event").getField(column).isNull()
        )

    rejection_reason = (
        F.when(
            F.col("_event").isNull()
            | F.col("_event").getField("_corrupt_record").isNotNull(),
            F.lit("malformed_json"),
        )
        .when(
            payload_event_id.isNull() | (payload_event_id == ""),
            F.lit("missing_event_id"),
        )
        .when(
            F.col("kafka_key").isNotNull()
            & (F.col("kafka_key") != payload_event_id),
            F.lit("event_id_mismatch"),
        )
        .when(payload_label.isNull() | (payload_label == ""), F.lit("missing_label"))
        .when(event_timestamp.isNull(), F.lit("invalid_ingestion_timestamp"))
        .when(missing_features, F.lit("missing_features"))
    )

    return (
        parsed.withColumn("event_id", payload_event_id)
        .withColumn("event_timestamp", event_timestamp)
        .withColumn("reject_reason", rejection_reason)
    )


def build_silver_events(classified_events):
    from pyspark.sql import functions as F

    fields = [
        F.col("event_id").alias("event_id"),
        *[
            F.when(
                F.isnan(F.col("_event").getField(column))
                | (
                    F.abs(F.col("_event").getField(column))
                    == F.lit(float("inf"))
                ),
                F.lit(0.0),
            )
            .otherwise(F.col("_event").getField(column))
            .alias(column)
            for column in NUMERIC_FEATURE_COLUMNS
        ],
        F.trim(F.col("_event").getField("Label")).alias("Label"),
        F.when(
            F.upper(F.trim(F.col("_event").getField("Label"))) == "BENIGN",
            F.lit(0),
        )
        .otherwise(F.lit(1))
        .alias("target"),
        F.col("_event").getField("source_file").alias("source_file"),
        F.col("event_timestamp").alias("ingestion_timestamp"),
        F.col("event_timestamp"),
        F.current_timestamp().alias("processing_timestamp"),
        F.col("kafka_key"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("kafka_timestamp"),
    ]
    return classified_events.filter(
        F.col("reject_reason").isNull()
    ).select(*fields)


def build_quarantine_events(classified_events):
    from pyspark.sql import functions as F

    return (
        classified_events.filter(F.col("reject_reason").isNotNull())
        .select(
            "event_id",
            "kafka_key",
            "raw_event",
            "reject_reason",
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "event_timestamp",
            F.current_timestamp().alias("quarantine_timestamp"),
        )
    )


def gold_aggregation_key(window_start, window_end, label: str) -> tuple:
    """Return the composite identity used by the Gold window aggregation."""
    return window_start, window_end, label


def write_gold_batch(batch_df, batch_id: int, gold_path: str) -> None:
    """Replace Gold with the complete aggregation snapshot for this micro-batch.

    In complete output mode, batch_df is the full aggregation state. Replacing
    the output makes retries idempotent; batch_id is not part of the table data.
    """
    (
        batch_df.write
        .mode("overwrite")
        .parquet(gold_path)
    )


def run_stream(
    bootstrap_servers: str,
    topic: str,
    bronze_path: str,
    silver_path: str,
    gold_path: str,
    checkpoint_path: str,
    quarantine_path: str = "storage/quarantine",
) -> None:
    spark = None
    bronze_query = None
    silver_query = None
    gold_query = None
    quarantine_query = None
    active_error = None

    try:
        spark = create_spark_session("SOC-STREAM Medallion Pipeline")
        from pyspark.sql import functions as F

        kafka_records = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load()
        )

        records = kafka_records.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_event"),
            "topic",
            "partition",
            "offset",
            F.col("timestamp").alias("kafka_timestamp"),
        )
        classified = classify_event_records(records)
        silver_events = build_silver_events(classified)

        bronze_output = classified.select(
            "event_id",
            "kafka_key",
            "raw_event",
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "reject_reason",
        )
        bronze_query = (
            bronze_output.writeStream.format("json")
            .option("path", bronze_path)
            .option(
                "checkpointLocation",
                (Path(checkpoint_path) / "bronze").as_posix(),
            )
            .outputMode("append")
            .start()
        )

        quarantine_output = build_quarantine_events(classified)
        quarantine_query = (
            quarantine_output.writeStream.format("parquet")
            .option("path", quarantine_path)
            .option(
                "checkpointLocation",
                (Path(checkpoint_path) / "quarantine").as_posix(),
            )
            .outputMode("append")
            .start()
        )

        # Spark drops events behind this watermark; duplicate IDs are bounded
        # to records whose event timestamps fall within the configured delay.
        deduplicated_events = (
            silver_events.withWatermark("event_timestamp", WATERMARK_DELAY)
            .dropDuplicatesWithinWatermark(["event_id"])
        )
        silver_query = (
            deduplicated_events.writeStream.format("parquet")
            .option("path", silver_path)
            .option(
                "checkpointLocation",
                (Path(checkpoint_path) / "silver").as_posix(),
            )
            .outputMode("append")
            .start()
        )

        Path(silver_path).mkdir(parents=True, exist_ok=True)
        silver_source = spark.readStream.schema(build_silver_schema()).parquet(
            silver_path
        )
        # Gold is a finite-replay aggregation for the CIC-IDS2017 dataset.
        # There is deliberately no event-time watermark here: with a finite
        # historical replay, no later event may arrive to close the windows.
        # Complete mode sends the full current aggregation state to foreachBatch.
        gold_aggregates = (
            silver_source
            .groupBy(
                F.window("event_timestamp", GOLD_WINDOW).alias("event_window"),
                "Label",
            )
            .agg(
                F.count("*").alias("event_count"),
                F.sum("target").alias("attack_count"),
                F.sum(
                    F.when(F.col("target") == 0, 1).otherwise(0)
                ).alias("benign_count"),
            )
            .select(
                F.col("event_window.start").alias("window_start"),
                F.col("event_window.end").alias("window_end"),
                "Label",
                "event_count",
                "attack_count",
                "benign_count",
            )
        )
        gold_query = (
            gold_aggregates.writeStream.foreachBatch(
                lambda batch_df, batch_id: write_gold_batch(
                    batch_df, batch_id, gold_path
                )
            )
            # New checkpoint because Gold's output mode and state semantics changed.
            .option(
                "checkpointLocation",
                (Path(checkpoint_path) / "gold_v2").as_posix(),
            )
            .outputMode("complete")
            .start()
        )

        spark.streams.awaitAnyTermination()
    except BaseException as error:
        active_error = error
        raise
    finally:
        cleanup_errors = []
        for query in (
            bronze_query,
            silver_query,
            gold_query,
            quarantine_query,
        ):
            if query is not None:
                try:
                    query.stop()
                except Exception as error:
                    cleanup_errors.append(error)

        if spark is not None:
            try:
                spark.stop()
            except Exception as error:
                cleanup_errors.append(error)

        if cleanup_errors:
            detail = "; ".join(str(error) for error in cleanup_errors)
            if active_error is None:
                raise RuntimeError(f"Erreur pendant l'arrêt de Spark: {detail}") from (
                    cleanup_errors[0]
                )
            active_error.add_note(
                f"Erreurs supplémentaires pendant l'arrêt de Spark: {detail}"
            )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SOC-STREAM Kafka to Bronze/Silver/Gold streaming processor"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "network-events"))
    parser.add_argument("--bronze", default="storage/bronze")
    parser.add_argument("--silver", default="storage/silver")
    parser.add_argument("--gold", default="storage/gold")
    parser.add_argument("--quarantine", default="storage/quarantine")
    parser.add_argument("--checkpoint", default="checkpoints/spark")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_stream(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        bronze_path=args.bronze,
        silver_path=args.silver,
        gold_path=args.gold,
        checkpoint_path=args.checkpoint,
        quarantine_path=args.quarantine,
    )


if __name__ == "__main__":
    main()
