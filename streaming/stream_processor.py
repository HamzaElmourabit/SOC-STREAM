from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import math
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[1]
load_dotenv(ROOT_DIR / ".env")

WATERMARK_DELAY = "10 minutes"
GOLD_WINDOW = "1 minute"

ICEBERG_VERSION = "1.12.0"
HADOOP_AWS_VERSION = "3.4.2"
ICEBERG_CATALOG = "soc_catalog"
ICEBERG_NAMESPACE = "soc_stream"

BRONZE_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.bronze"
SILVER_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.silver"
GOLD_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.gold"
QUARANTINE_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.quarantine"

NUMERIC_FEATURE_COLUMNS = (
    "ACK Flag Count", "act_data_pkt_fwd", "Active Max", "Active Mean",
    "Active Min", "Active Std", "Average Packet Size", "Avg Bwd Segment Size",
    "Avg Fwd Segment Size", "Bwd Avg Bulk Rate", "Bwd Avg Bytes/Bulk",
    "Bwd Avg Packets/Bulk", "Bwd Header Length", "Bwd IAT Max",
    "Bwd IAT Mean", "Bwd IAT Min", "Bwd IAT Std", "Bwd IAT Total",
    "Bwd Packet Length Max", "Bwd Packet Length Mean", "Bwd Packet Length Min",
    "Bwd Packet Length Std", "Bwd Packets/s", "Bwd PSH Flags", "Bwd URG Flags",
    "CWE Flag Count", "Destination Port", "Down/Up Ratio", "ECE Flag Count",
    "FIN Flag Count", "Flow Bytes/s", "Flow Duration", "Flow IAT Max",
    "Flow IAT Mean", "Flow IAT Min", "Flow IAT Std", "Flow Packets/s",
    "Fwd Avg Bulk Rate", "Fwd Avg Bytes/Bulk", "Fwd Avg Packets/Bulk",
    "Fwd Header Length", "Fwd Header Length.1", "Fwd IAT Max",
    "Fwd IAT Mean", "Fwd IAT Min", "Fwd IAT Std", "Fwd IAT Total",
    "Fwd Packet Length Max", "Fwd Packet Length Mean", "Fwd Packet Length Min",
    "Fwd Packet Length Std", "Fwd Packets/s", "Fwd PSH Flags", "Fwd URG Flags",
    "Idle Max", "Idle Mean", "Idle Min", "Idle Std", "Init_Win_bytes_backward",
    "Init_Win_bytes_forward", "Max Packet Length", "min_seg_size_forward",
    "Min Packet Length", "Packet Length Mean", "Packet Length Std",
    "Packet Length Variance", "PSH Flag Count", "RST Flag Count",
    "Subflow Bwd Bytes", "Subflow Bwd Packets", "Subflow Fwd Bytes",
    "Subflow Fwd Packets", "SYN Flag Count", "Total Backward Packets",
    "Total Fwd Packets", "Total Length of Bwd Packets",
    "Total Length of Fwd Packets", "URG Flag Count",
)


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
    if raw_label is None or not str(raw_label).strip():
        raise InvalidEventError("missing_label")
    label = str(raw_label).strip()
    event["Label"] = label
    event["target"] = 0 if label.upper() == "BENIGN" else 1

    for key, value in event.items():
        if isinstance(value, float) and not math.isfinite(value):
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


def configure_python() -> str:
    """Ensure Spark driver and Python workers use the active Python interpreter."""
    python_executable = os.environ.get("PYSPARK_PYTHON") or sys.executable
    os.environ["PYSPARK_PYTHON"] = python_executable
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return python_executable


def configure_java() -> str:
    """Select an installed JDK 17 before PySpark starts the JVM."""
    if os.name != "nt":
        java_executable = shutil.which("java")
        if java_executable:
            return java_executable
        raise RuntimeError("Java 17 requis pour Spark ; installez un JDK dans le conteneur.")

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
    if os.name != "nt":
        return Path(os.getenv("HADOOP_HOME", "/tmp"))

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
    """Create Spark with Kafka, Iceberg and MinIO/S3A support."""
    python_executable = configure_python()
    configure_java()
    configure_hadoop()

    required_env = ("MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD")
    missing = [name for name in required_env if not os.getenv(name)]
    if missing:
        raise RuntimeError(
            "Variables MinIO manquantes dans .env : " + ", ".join(missing)
        )

    endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    bucket = os.getenv("MINIO_BUCKET", "soc-stream")
    region = os.getenv("MINIO_REGION", "us-east-1")
    driver_host = os.getenv("SPARK_LOCAL_IP", "127.0.0.1")

    from pyspark import __version__ as spark_version
    from pyspark.sql import SparkSession

    packages = ",".join(
        [
            f"org.apache.spark:spark-sql-kafka-0-10_2.13:{spark_version}",
            f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{ICEBERG_VERSION}",
            f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}",
        ]
    )

    return (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.host", driver_host)
        .config("spark.driver.bindAddress", driver_host)
        .config("spark.pyspark.python", python_executable)
        .config("spark.pyspark.driver.python", os.environ["PYSPARK_DRIVER_PYTHON"])
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars.packages", packages)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(
            f"spark.sql.catalog.{ICEBERG_CATALOG}",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config(f"spark.sql.catalog.{ICEBERG_CATALOG}.type", "hadoop")
        .config(
            f"spark.sql.catalog.{ICEBERG_CATALOG}.warehouse",
            f"s3a://{bucket}/warehouse",
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            endpoint,
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ["MINIO_ROOT_USER"],
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.environ["MINIO_ROOT_PASSWORD"],
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", region)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )


def build_event_schema():
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    return StructType(
        [
            StructField("event_id", StringType(), True),
            *[StructField(column, DoubleType(), True) for column in NUMERIC_FEATURE_COLUMNS],
            StructField("Label", StringType(), True),
            StructField("target", DoubleType(), True),
            StructField("source_file", StringType(), True),
            StructField("ingestion_timestamp", StringType(), True),
            StructField("_corrupt_record", StringType(), True),
        ]
    )


def build_silver_schema():
    from pyspark.sql.types import (
        DoubleType, IntegerType, LongType, StringType,
        StructField, StructType, TimestampType,
    )

    return StructType(
        [
            StructField("event_id", StringType(), True),
            *[StructField(column, DoubleType(), True) for column in NUMERIC_FEATURE_COLUMNS],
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
    )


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
        missing_features = missing_features | F.col("_event").getField(column).isNull()

    rejection_reason = (
        F.when(
            F.col("_event").isNull()
            | F.col("_event").getField("_corrupt_record").isNotNull(),
            F.lit("malformed_json"),
        )
        .when(payload_event_id.isNull() | (payload_event_id == ""), F.lit("missing_event_id"))
        .when(
            F.col("kafka_key").isNotNull() & (F.col("kafka_key") != payload_event_id),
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
                | (F.abs(F.col("_event").getField(column)) == F.lit(float("inf"))),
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
    return classified_events.filter(F.col("reject_reason").isNull()).select(*fields)


def build_quarantine_events(classified_events):
    from pyspark.sql import functions as F

    return (
        classified_events.filter(F.col("reject_reason").isNotNull())
        .select(
            "event_id", "kafka_key", "raw_event", "reject_reason",
            "topic", "partition", "offset", "kafka_timestamp",
            "event_timestamp",
            F.current_timestamp().alias("quarantine_timestamp"),
        )
    )

def gold_aggregation_key(window_start, window_end, label: str) -> tuple:
    """Return the composite identity used by Gold aggregation."""
    return window_start, window_end, label


def write_gold_batch(batch_df, batch_id: int, gold_path: str) -> None:
    """Legacy Parquet writer retained for backward compatibility."""
    (
        batch_df.write
        .mode("overwrite")
        .parquet(gold_path)
    )
def _s3_request(
    method: str,
    endpoint: str,
    bucket: str,
    access_key: str,
    secret_key: str,
    region: str,
) -> int:
    """Send a SigV4-signed path-style S3 request without external dependencies."""
    parsed = urlsplit(endpoint.rstrip("/"))
    host = parsed.netloc
    base_path = parsed.path.rstrip("/")
    canonical_uri = f"{base_path}/{quote(bucket, safe='-_.~')}"

    now = datetime.now(timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(b"").hexdigest()

    canonical_headers = (
        f"host:{host}\n"
        f"x-amz-content-sha256:{payload_hash}\n"
        f"x-amz-date:{amz_date}\n"
    )
    signed_headers = "host;x-amz-content-sha256;x-amz-date"
    canonical_request = "\n".join(
        [
            method,
            canonical_uri,
            "",
            canonical_headers,
            signed_headers,
            payload_hash,
        ]
    )

    credential_scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            credential_scope,
            hashlib.sha256(canonical_request.encode("utf-8")).hexdigest(),
        ]
    )

    def _sign(key: bytes, message: str) -> bytes:
        return hmac.new(key, message.encode("utf-8"), hashlib.sha256).digest()

    signing_key = _sign(
        _sign(
            _sign(
                _sign(f"AWS4{secret_key}".encode("utf-8"), date_stamp),
                region,
            ),
            "s3",
        ),
        "aws4_request",
    )
    signature = hmac.new(
        signing_key, string_to_sign.encode("utf-8"), hashlib.sha256
    ).hexdigest()
    authorization = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, "
        f"SignedHeaders={signed_headers}, Signature={signature}"
    )

    request = Request(
        f"{parsed.scheme}://{host}{canonical_uri}",
        method=method,
        headers={
            "Host": host,
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
            "Authorization": authorization,
        },
    )
    try:
        with urlopen(request, timeout=10) as response:
            return response.status
    except HTTPError as error:
        return error.code


def ensure_minio_bucket(
    endpoint: str | None = None,
    bucket: str | None = None,
    access_key: str | None = None,
    secret_key: str | None = None,
    region: str | None = None,
) -> None:
    """Create the target MinIO S3 bucket if it does not already exist."""
    endpoint = endpoint or os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    bucket = bucket or os.getenv("MINIO_BUCKET", "soc-stream")
    access_key = access_key or os.getenv("MINIO_ROOT_USER")
    secret_key = secret_key or os.getenv("MINIO_ROOT_PASSWORD")
    region = region or os.getenv("MINIO_REGION", "us-east-1")

    if not access_key or not secret_key:
        raise RuntimeError(
            "Variables MinIO manquantes dans .env : MINIO_ROOT_USER, MINIO_ROOT_PASSWORD"
        )

    try:
        status = _s3_request("HEAD", endpoint, bucket, access_key, secret_key, region)
        if status == 200:
            return
        if status == 404:
            create_status = _s3_request(
                "PUT", endpoint, bucket, access_key, secret_key, region
            )
            if create_status in (200, 409):
                return
            raise RuntimeError(
                f"Impossible de créer le bucket MinIO '{bucket}' sur {endpoint} (HTTP {create_status})."
            )
        raise RuntimeError(
            f"Erreur lors de la vérification du bucket MinIO '{bucket}' sur {endpoint} (HTTP {status})."
        )
    except URLError as error:
        raise RuntimeError(
            f"MinIO est inaccessible sur {endpoint} ({error.reason}). "
            "Démarrez MinIO avec : docker compose up -d minio"
        ) from error


def ensure_iceberg_table(spark, table_name: str, schema) -> None:
    """Create an empty Iceberg table only when it does not already exist."""
    if not spark.catalog.tableExists(table_name):
        from pyspark.sql import functions as F

        empty_columns = [
            F.lit(None).cast(field.dataType).alias(field.name)
            for field in schema.fields
        ]
        spark.range(0).select(*empty_columns).writeTo(table_name).using("iceberg").create()


def ensure_iceberg_namespace(spark) -> None:
    ensure_minio_bucket()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}")


def start_iceberg_append_stream(
    dataframe,
    table_name: str,
    checkpoint: Path,
    query_name: str,
    available_now: bool = False,
):
    writer = (
        dataframe.writeStream
        .queryName(query_name)
        .format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", checkpoint.as_posix())
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    return writer.toTable(table_name)


def merge_bronze_batch(batch_df, batch_id: int, table_name: str = BRONZE_TABLE) -> None:
    """Keep one Bronze row per Kafka coordinate, including across replays."""
    if batch_df.isEmpty():
        return

    source_view = f"_soc_stream_bronze_batch_{batch_id}"
    batch_df.dropDuplicates(["topic", "partition", "offset"]).createOrReplaceTempView(source_view)
    try:
        batch_df.sparkSession.sql(
            f"""
            MERGE INTO {table_name} AS target
            USING {source_view} AS source
            ON target.topic = source.topic
              AND target.partition = source.partition
              AND target.offset = source.offset
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        batch_df.sparkSession.catalog.dropTempView(source_view)


def start_iceberg_bronze_stream(
    dataframe,
    checkpoint: Path,
    available_now: bool = False,
):
    """Write Bronze idempotently even if a different checkpoint replays Kafka."""
    writer = (
        dataframe.writeStream
        .queryName("soc_stream_bronze_idempotent")
        .outputMode("append")
        .option("checkpointLocation", checkpoint.as_posix())
        .foreachBatch(
            lambda batch_df, batch_id: merge_bronze_batch(
                batch_df, batch_id, BRONZE_TABLE
            )
        )
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def merge_silver_batch(batch_df, batch_id: int, table_name: str = SILVER_TABLE) -> None:
    """Insert only unseen event IDs from one micro-batch into Iceberg.

    A batch can contain re-published Kafka messages. Removing duplicates in
    the batch and merging against the persistent Silver table makes bounded
    replays idempotent across watermark windows and process restarts.
    """
    if batch_df.isEmpty():
        return

    source_view = f"_soc_stream_silver_batch_{batch_id}"
    batch_df.dropDuplicates(["event_id"]).createOrReplaceTempView(source_view)
    try:
        batch_df.sparkSession.sql(
            f"""
            MERGE INTO {table_name} AS target
            USING {source_view} AS source
            ON target.event_id = source.event_id
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    finally:
        batch_df.sparkSession.catalog.dropTempView(source_view)


def start_iceberg_silver_stream(
    dataframe,
    table_name: str,
    checkpoint: Path,
    available_now: bool = False,
):
    """Start the Silver upsert sink with a dedicated, versioned checkpoint."""
    writer = (
        dataframe.writeStream
        .queryName("soc_stream_silver_idempotent")
        .outputMode("append")
        .option("checkpointLocation", checkpoint.as_posix())
        .foreachBatch(
            lambda batch_df, batch_id: merge_silver_batch(
                batch_df, batch_id, table_name
            )
        )
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    return writer.start()


def run_stream(
    bootstrap_servers: str,
    topic: str,
    bronze_path: str | None = None,
    silver_path: str | None = None,
    gold_path: str | None = None,
    checkpoint_path: str = "checkpoints/spark_nifi_iceberg",
    quarantine_path: str | None = None,
    once: bool = False,
) -> None:
    """Stream Kafka events into Iceberg Bronze/Silver/Gold/Quarantine tables.

    The old Parquet path arguments are retained for CLI/API compatibility but
    are intentionally not used by the Iceberg sinks.
    """
    spark = None
    queries = []
    active_error = None

    try:
        spark = create_spark_session("SOC-STREAM Iceberg Medallion Pipeline")
        from pyspark.sql import functions as F

        ensure_iceberg_namespace(spark)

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
            "topic", "partition", "offset",
            F.col("timestamp").alias("kafka_timestamp"),
        )
        classified = classify_event_records(records)
        silver_events = build_silver_events(classified)

        bronze_output = classified.select(
            "event_id", "kafka_key", "raw_event", "topic",
            "partition", "offset", "kafka_timestamp", "reject_reason",
        )
        quarantine_output = build_quarantine_events(classified)

        # Create table metadata before starting streaming writers.
        ensure_iceberg_table(spark, BRONZE_TABLE, bronze_output.schema)
        ensure_iceberg_table(spark, SILVER_TABLE, build_silver_schema())
        ensure_iceberg_table(spark, QUARANTINE_TABLE, quarantine_output.schema)

        checkpoint_root = Path(checkpoint_path)
        checkpoint_root.mkdir(parents=True, exist_ok=True)

        queries.append(
            start_iceberg_bronze_stream(
                bronze_output,
                checkpoint_root / "bronze",
                available_now=once,
            )
        )
        queries.append(
            start_iceberg_append_stream(
                quarantine_output, QUARANTINE_TABLE,
                checkpoint_root / "quarantine", "soc_stream_quarantine",
                available_now=once,
            )
        )

        queries.append(
            start_iceberg_silver_stream(
                silver_events, SILVER_TABLE,
                checkpoint_root / "silver_idempotent_v1",
                available_now=once,
            )
        )

        # Read Silver as an Iceberg streaming source. Gold is a complete
        # aggregation snapshot, so Iceberg replaces its contents per micro-batch.
        silver_source = (
            spark.readStream.format("iceberg")
            .load(SILVER_TABLE)
        )
        gold_aggregates = (
            silver_source
            .groupBy(
                F.window("event_timestamp", GOLD_WINDOW).alias("event_window"),
                "Label",
            )
            .agg(
                F.count("*").alias("event_count"),
                F.sum("target").alias("attack_count"),
                F.sum(F.when(F.col("target") == 0, 1).otherwise(0)).alias("benign_count"),
            )
            .select(
                F.col("event_window.start").alias("window_start"),
                F.col("event_window.end").alias("window_end"),
                "Label", "event_count", "attack_count", "benign_count",
            )
        )
        ensure_iceberg_table(spark, GOLD_TABLE, gold_aggregates.schema)

        if once:
            for query in queries:
                query.awaitTermination()

            silver_batch = spark.read.format("iceberg").load(SILVER_TABLE)
            gold_batch = (
                silver_batch
                .groupBy(
                    F.window("event_timestamp", GOLD_WINDOW).alias("event_window"),
                    "Label",
                )
                .agg(
                    F.count("*").alias("event_count"),
                    F.sum("target").alias("attack_count"),
                    F.sum(F.when(F.col("target") == 0, 1).otherwise(0)).alias("benign_count"),
                )
                .select(
                    F.col("event_window.start").alias("window_start"),
                    F.col("event_window.end").alias("window_end"),
                    "Label", "event_count", "attack_count", "benign_count",
                )
            )
            gold_batch.writeTo(GOLD_TABLE).overwrite(F.lit(True))
        else:
            gold_query = (
                gold_aggregates.writeStream
                .queryName("soc_stream_gold")
                .format("iceberg")
                .outputMode("complete")
                .option("checkpointLocation", (checkpoint_root / "gold").as_posix())
                .toTable(GOLD_TABLE)
            )
            queries.append(gold_query)
            spark.streams.awaitAnyTermination()

    except BaseException as error:
        active_error = error
        raise
    finally:
        cleanup_errors = []
        for query in queries:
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
                raise RuntimeError(f"Erreur pendant l'arrêt de Spark: {detail}") from cleanup_errors[0]
            active_error.add_note(
                f"Erreurs supplémentaires pendant l'arrêt de Spark: {detail}"
            )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SOC-STREAM Kafka to Iceberg Bronze/Silver/Gold streaming processor"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "network-events"))
    parser.add_argument(
        "--checkpoint",
        default="checkpoints/spark_nifi_iceberg",
        help="Nouveau checkpoint dédié aux sinks Iceberg (ne pas réutiliser les checkpoints Parquet).",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Traite les événements Kafka disponibles puis termine (mode Airflow/batch).",
    )
    # Legacy path options retained to avoid breaking existing launch commands.
    parser.add_argument("--bronze", default=None)
    parser.add_argument("--silver", default=None)
    parser.add_argument("--gold", default=None)
    parser.add_argument("--quarantine", default=None)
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
        once=args.once,
    )


if __name__ == "__main__":
    main()
