"""Étape 6 : Prédiction (inférence) sur de nouvelles données réseau avec le PipelineModel sauvegardé."""

import argparse
import sys
from pathlib import Path
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.explore import get_clean_columns_from_csv
from src.preprocessing import apply_stateless_preprocessing, clean_column_names
from src.spark_utils import MODELS_DIR, create_spark_session


def predict_on_dataframe(
    df_new: DataFrame, model_path: Path | None = None
) -> DataFrame:
    """
    Charge le PipelineModel sauvegardé et prédit BENIGN (0) / ATTACK (1)
    ainsi que la probabilité d'attaque sur un DataFrame Spark brut.
    """
    resolved_model_path = model_path or (MODELS_DIR / "best_rf_pipeline")
    if not resolved_model_path.exists():
        raise FileNotFoundError(
            f"Modèle introuvable : {resolved_model_path}. Lancez d'abord src/train.py."
        )

    pipeline_model = PipelineModel.load(str(resolved_model_path))

    df_cleaned = clean_column_names(df_new)
    has_label = "Label" in df_cleaned.columns
    df_prepared = apply_stateless_preprocessing(df_cleaned, include_label=has_label)

    preds = pipeline_model.transform(df_prepared)
    preds = (
        preds.withColumn("probs", vector_to_array(F.col("probability")))
        .withColumn("attack_probability", F.round(F.col("probs")[1], 4))
        .withColumn(
            "predicted_class",
            F.when(F.col("prediction") == 1.0, F.lit("ATTACK")).otherwise(F.lit("BENIGN")),
        )
    )
    return preds


def predict_csv(
    input_csv: Path, output_csv: Path | None = None, model_path: Path | None = None
) -> None:
    """Lit un CSV de nouveaux flux réseau, exécute la prédiction et exporte les résultats."""
    spark = create_spark_session("CIC-IDS-2017-Predict", driver_memory="2g")
    try:
        clean_cols = get_clean_columns_from_csv(input_csv)
        df_raw = (
            spark.read.option("header", "true")
            .option("inferSchema", "false")
            .csv(str(input_csv))
            .toDF(*clean_cols)
        )
        preds = predict_on_dataframe(df_raw, model_path=model_path)

        display_cols = [
            "Destination Port",
            "Flow Duration",
            "Total_Packets",
            "Total_Bytes",
            "prediction",
            "predicted_class",
            "attack_probability",
        ]
        if "label" in preds.columns:
            display_cols.append("label")

        result_df = preds.select(*[c for c in display_cols if c in preds.columns])
        print("Aperçu des prédictions :", flush=True)
        result_df.show(20, truncate=False)

        summary = result_df.groupBy("predicted_class").count().collect()
        print("Résumé des prédictions :", {r["predicted_class"]: r["count"] for r in summary}, flush=True)

        if output_csv:
            output_csv.parent.mkdir(parents=True, exist_ok=True)
            result_df.toPandas().to_csv(output_csv, index=False)
            print(f"Prédictions exportées dans : {output_csv}", flush=True)
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Prédiction d'intrusions réseau (BENIGN=0 / ATTACK=1) avec Spark Random Forest."
    )
    parser.add_argument(
        "--input",
        type=Path,
        required=True,
        help="Chemin vers un fichier CSV de nouveaux flux réseau.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Chemin optionnel du fichier CSV de sortie avec les prédictions.",
    )
    parser.add_argument(
        "--model",
        type=Path,
        default=MODELS_DIR / "best_rf_pipeline",
        help="Chemin vers le PipelineModel Spark sauvegardé.",
    )
    args = parser.parse_args()
    predict_csv(args.input, args.output, args.model)


if __name__ == "__main__":
    main()
