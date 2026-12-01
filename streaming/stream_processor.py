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


def normalize_event(raw_event: dict) -> dict:
    """Apply the small, deterministic transformations shared by Bronze and Silver."""
    event = dict(raw_event)
    event_id = event.get("event_id")
    if not event_id:
        raise ValueError("event_id is required")

    label = str(event.get("Label", "")).strip()
    event["Label"] = label
    event["target"] = 1 if label.upper() != "BENIGN" else 0

    numeric_columns = [
        key
        for key, value in event.items()
        if isinstance(value, (int, float)) and not isinstance(value, bool)
    ]
    for key in numeric_columns:
        value = event[key]
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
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
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0",
        )
        .getOrCreate()
    )


def run_stream(
    bootstrap_servers: str,
    topic: str,
    bronze_path: str,
    silver_path: str,
    gold_path: str,
    checkpoint_path: str,
) -> None:
    spark = create_spark_session("SOC-STREAM Medallion Pipeline")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    bronze = kafka_stream.selectExpr(
        "CAST(key AS STRING) AS event_id",
        "CAST(value AS STRING) AS raw_event",
        "topic",
        "partition",
        "offset",
        "timestamp AS kafka_timestamp",
    )

    bronze.writeStream.format("json").option(
        "path", bronze_path
    ).option("checkpointLocation", f"{checkpoint_path}/bronze").outputMode(
        "append"
    ).start()

    sample_files = sorted((ROOT_DIR / "data" / "samples").glob("*.jsonl"))
    if not sample_files:
        raise FileNotFoundError(
            "Aucun fichier JSONL disponible pour inférer le schéma Silver"
        )
    silver_schema = spark.read.json(str(sample_files[0])).schema

    from pyspark.sql import functions as F

    silver = (
        bronze.select(
            F.from_json(F.col("raw_event"), silver_schema).alias("event"),
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
        )
        .select("event.*", "topic", "partition", "offset", "kafka_timestamp")
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .dropDuplicates(["event_id"])
    )

    silver_valid = silver.filter(
        F.col("event_id").isNotNull()
        & F.col("Label").isNotNull()
        & F.col("target").isin(0, 1)
    )

    silver_valid.writeStream.format("parquet").option(
        "path", silver_path
    ).option("checkpointLocation", f"{checkpoint_path}/silver").outputMode(
        "append"
    ).start()

    def write_gold(batch_df, batch_id: int) -> None:
        gold = (
            batch_df.withColumn(
                "event_window",
                F.window(F.col("ingestion_timestamp"), "1 minute"),
            )
            .groupBy("event_window", "Label")
            .agg(
                F.count("*").alias("event_count"),
                F.sum("target").alias("attack_count"),
            )
            .select(
                F.col("event_window.start").alias("window_start"),
                F.col("event_window.end").alias("window_end"),
                "Label",
                "event_count",
                "attack_count",
            )
        )
        (
            gold.write.mode("append").option(
                "mergeSchema", "true"
            ).parquet(gold_path)
        )

    gold_query = (
        silver_valid.writeStream.foreachBatch(write_gold)
        .option("checkpointLocation", f"{checkpoint_path}/gold")
        .outputMode("update")
        .start()
    )

    gold_query.awaitTermination()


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
    )


if __name__ == "__main__":
    main()
