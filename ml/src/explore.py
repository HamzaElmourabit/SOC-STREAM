"""Read and cache the prepared CIC-IDS-2017 JSONL events as Parquet."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from streaming.stream_processor import NUMERIC_FEATURE_COLUMNS

from ml.src.spark_utils import DATA_PROCESSED_DIR, DATA_RAW_DIR, OUTPUTS_DIR, create_spark_session


def load_and_parse_events(spark) -> DataFrame:
    """Load prepared CIC-IDS-2017 JSONL files, retaining only model inputs and label."""
    jsonl_files = sorted(DATA_RAW_DIR.glob("*.jsonl"))
    if not jsonl_files:
        raise FileNotFoundError(f"Aucun événement JSONL trouvé dans {DATA_RAW_DIR}")

    schema = StructType(
        [
            StructField(column, DoubleType(), nullable=True)
            for column in NUMERIC_FEATURE_COLUMNS
        ]
        + [StructField("Label", StringType(), nullable=True)]
    )
    dataframe = spark.read.schema(schema).json([str(path) for path in jsonl_files])
    return dataframe.withColumn("Label", F.upper(F.trim("Label"))).filter(
        F.col("Label").isNotNull() & (F.col("Label") != "")
    )


def run_eda() -> dict:
    """Write a compact label and data-quality summary under ml/outputs."""
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    DATA_PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
    parsed_path = DATA_PROCESSED_DIR / "cicids2017_parsed.parquet"
    spark = create_spark_session("SOC-STREAM-ML-EDA")
    try:
        if not parsed_path.exists():
            load_and_parse_events(spark).write.mode("errorifexists").parquet(str(parsed_path))
        dataframe = spark.read.parquet(str(parsed_path))
        total_rows = dataframe.count()
        label_counts = {
            row["Label"]: int(row["count"])
            for row in dataframe.groupBy("Label").count().collect()
        }
        bad_expressions = []
        for column in NUMERIC_FEATURE_COLUMNS:
            value = F.col(f"`{column}`")
            bad = (
                value.isNull()
                | F.isnan(value)
                | (value == float("inf"))
                | (value == float("-inf"))
            )
            bad_expressions.append(
                F.sum(F.when(bad, 1).otherwise(0)).alias(f"{column}__bad")
            )
        bad_stats = dataframe.agg(*bad_expressions).first().asDict()
        bad_value_counts = {
            column: int(bad_stats[f"{column}__bad"] or 0)
            for column in NUMERIC_FEATURE_COLUMNS
            if bad_stats[f"{column}__bad"]
        }

        summary = {
            "total_rows": total_rows,
            "total_features": len(NUMERIC_FEATURE_COLUMNS),
            "label_counts": label_counts,
            "bad_value_counts": bad_value_counts,
        }
        output_path = OUTPUTS_DIR / "eda_summary.json"
        output_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"EDA sauvegardée : {output_path}", flush=True)
        return summary
    finally:
        spark.stop()


if __name__ == "__main__":
    run_eda()
