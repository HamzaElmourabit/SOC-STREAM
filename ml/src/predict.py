"""Score CIC-IDS-2017 CSV or prepared JSONL events with the saved Spark model."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from streaming.stream_processor import NUMERIC_FEATURE_COLUMNS

from ml.src.explore import DATA_RAW_DIR
from ml.src.preprocessing import apply_stateless_preprocessing, clean_column_names
from ml.src.spark_utils import MODELS_DIR, OUTPUTS_DIR, create_spark_session


def predict_on_dataframe(
    dataframe: DataFrame,
    model_path: Path | None = None,
) -> DataFrame:
    """Apply the saved pipeline and return BENIGN/ATTACK label and probability."""
    resolved_model_path = model_path or (MODELS_DIR / "best_rf_pipeline")
    if not resolved_model_path.exists():
        raise FileNotFoundError(
            f"Modèle absent : {resolved_model_path}. Exécutez d'abord ml.src.train."
        )
    model = PipelineModel.load(str(resolved_model_path))
    dataframe = clean_column_names(dataframe)
    if (
        "Fwd Header Length.1" not in dataframe.columns
        and "Fwd Header Length_dup_1" in dataframe.columns
    ):
        dataframe = dataframe.withColumn(
            "Fwd Header Length.1",
            F.col("`Fwd Header Length_dup_1`"),
        )
    has_label = "Label" in dataframe.columns
    required = [column for column in NUMERIC_FEATURE_COLUMNS if column in dataframe.columns]
    missing = [column for column in NUMERIC_FEATURE_COLUMNS if column not in required]
    if missing:
        raise ValueError(f"Features absentes du fichier d'entrée : {missing}")
    selected = required + (["Label"] if has_label else [])
    if "event_id" in dataframe.columns:
        selected.append("event_id")
    prepared = apply_stateless_preprocessing(
        dataframe.select(*[F.col(f"`{column}`") for column in selected]),
        include_label=has_label,
    )
    predictions = model.transform(prepared)
    return (
        predictions.withColumn("attack_probability", F.round(vector_to_array("probability")[1], 4))
        .withColumn(
            "predicted_class",
            F.when(F.col("prediction") == 1.0, "ATTACK").otherwise("BENIGN"),
        )
    )


def read_input(spark, input_path: Path) -> DataFrame:
    if not input_path.is_file():
        raise FileNotFoundError(input_path)
    if input_path.suffix.lower() == ".jsonl":
        schema = StructType(
            [StructField("event_id", StringType(), True)]
            + [StructField(column, DoubleType(), True) for column in NUMERIC_FEATURE_COLUMNS]
            + [StructField("Label", StringType(), True)]
        )
        return spark.read.schema(schema).json(str(input_path))

    with input_path.open("r", encoding="utf-8", errors="replace") as source:
        header = source.readline()
    names = [name.strip() for name in header.rstrip("\r\n").split(",")]
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .csv(str(input_path))
        .toDF(*names)
    )


def predict_file(
    input_path: Path,
    output_path: Path | None = None,
    model_path: Path | None = None,
) -> None:
    spark = create_spark_session("SOC-STREAM-ML-Predict")
    try:
        predictions = predict_on_dataframe(read_input(spark, input_path), model_path)
        columns = [
            "event_id",
            "Destination Port",
            "Flow Duration",
            "Total_Packets",
            "Total_Bytes",
            "prediction",
            "predicted_class",
            "attack_probability",
        ]
        if "label" in predictions.columns:
            columns.append("label")
        display = predictions.select(
            *[F.col(f"`{column}`") for column in columns if column in predictions.columns]
        )
        display.show(20, truncate=False)
        if output_path:
            output_path.parent.mkdir(parents=True, exist_ok=True)
            display.toPandas().to_csv(output_path, index=False)
            print(f"Prédictions enregistrées : {output_path}", flush=True)
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Scorer des flux avec le Random Forest SOC-STREAM")
    parser.add_argument("--input", type=Path, required=True, help="CSV ou JSONL")
    parser.add_argument("--output", type=Path, default=OUTPUTS_DIR / "predictions.csv")
    parser.add_argument("--model", type=Path, default=MODELS_DIR / "best_rf_pipeline")
    args = parser.parse_args()
    predict_file(args.input, args.output, args.model)


if __name__ == "__main__":
    main()
