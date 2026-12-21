"""Train and compare Random Forest models with Spark MLlib and MLflow."""

from __future__ import annotations

import argparse
import json
import tempfile
import time
from pathlib import Path

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.stream_processor import NUMERIC_FEATURE_COLUMNS

from ml.src.evaluate import (
    evaluate_binary_predictions,
    save_confusion_matrix_plot,
    save_feature_importance_plot,
)
from ml.src.explore import load_and_parse_events
from ml.src.preprocessing import (
    add_class_weights,
    apply_stateless_preprocessing,
    find_constant_columns,
    stratified_train_test_split,
)
from ml.src.spark_utils import (
    ARTIFACTS_DIR,
    DATA_PROCESSED_DIR,
    DATA_RAW_DIR,
    MLFLOW_TRACKING_URI,
    ML_ROOT,
    MODELS_DIR,
    OUTPUTS_DIR,
    create_spark_session,
)

EXPERIMENT_NAME = "SOC-STREAM-CIC-IDS-2017-RandomForest"
SEED = 42


def prepare_train_test_datasets(
    spark,
    rebuild: bool = False,
    max_rows: int | None = None,
) -> tuple[DataFrame, DataFrame]:
    """Prepare deterministic cached train/test Parquet splits."""
    cache_dir = DATA_PROCESSED_DIR
    if max_rows is not None:
        if max_rows < 100:
            raise ValueError("--max-rows doit être au moins 100 pour garder les deux classes.")
        cache_dir = DATA_PROCESSED_DIR / f"bounded_{max_rows}"
    train_path = cache_dir / "train.parquet"
    test_path = cache_dir / "test.parquet"
    if train_path.exists() and test_path.exists() and not rebuild:
        print("Chargement des splits train/test existants...", flush=True)
        return spark.read.parquet(str(train_path)), spark.read.parquet(str(test_path))

    parsed_path = DATA_PROCESSED_DIR / "cicids2017_parsed.parquet"
    if parsed_path.exists() and not rebuild:
        raw_df = spark.read.parquet(str(parsed_path))
    else:
        raw_df = load_and_parse_events(spark)
        DATA_PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
        raw_df.write.mode("overwrite").parquet(str(parsed_path))

    clean_df = apply_stateless_preprocessing(raw_df, include_label=True).dropDuplicates()
    if max_rows is not None:
        rows_per_class = max_rows // 2
        clean_df = (
            clean_df.filter(F.col("label") == 0.0)
            .orderBy(F.rand(SEED))
            .limit(rows_per_class)
            .unionByName(
                clean_df.filter(F.col("label") == 1.0)
                .orderBy(F.rand(SEED))
                .limit(rows_per_class)
            )
        )
    train_df, test_df = stratified_train_test_split(clean_df, seed=SEED)
    cache_dir.mkdir(parents=True, exist_ok=True)
    train_df.write.mode("overwrite").parquet(str(train_path))
    test_df.write.mode("overwrite").parquet(str(test_path))
    return spark.read.parquet(str(train_path)), spark.read.parquet(str(test_path))


def build_rf_pipeline(
    feature_cols: list[str],
    num_trees: int,
    max_depth: int,
    max_bins: int = 32,
    weight_col: str | None = None,
) -> Pipeline:
    """Build Imputer -> VectorAssembler -> RandomForestClassifier."""
    imputed_cols = [f"{column}__imputed" for column in feature_cols]
    imputer = Imputer(
        inputCols=feature_cols,
        outputCols=imputed_cols,
        strategy="median",
    )
    assembler = VectorAssembler(
        inputCols=imputed_cols,
        outputCol="features",
        handleInvalid="error",
    )
    rf_kwargs = {
        "labelCol": "label",
        "featuresCol": "features",
        "numTrees": num_trees,
        "maxDepth": max_depth,
        "maxBins": max_bins,
        "featureSubsetStrategy": "sqrt",
        "seed": SEED,
    }
    if weight_col:
        rf_kwargs["weightCol"] = weight_col
    return Pipeline(
        stages=[imputer, assembler, RandomForestClassifier(**rf_kwargs)]
    )


def run_training_experiments(
    rebuild_split: bool = False,
    max_rows: int | None = None,
    selected_runs: list[str] | None = None,
) -> dict:
    """Run three tracked RF configurations and save the F1-best model locally."""
    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    if mlflow.get_experiment_by_name(EXPERIMENT_NAME) is None:
        mlflow.create_experiment(
            EXPERIMENT_NAME,
            artifact_location=ARTIFACTS_DIR.as_uri(),
        )
    mlflow.set_experiment(EXPERIMENT_NAME)

    spark = create_spark_session("SOC-STREAM-CIC-IDS-2017-Train-RF")
    try:
        train_df, test_df = prepare_train_test_datasets(
            spark,
            rebuild=rebuild_split,
            max_rows=max_rows,
        )
        all_columns = [column for column in train_df.columns if column != "label"]
        constant_columns = find_constant_columns(train_df, all_columns)
        features = [column for column in all_columns if column not in constant_columns]
        if not features:
            raise ValueError("Toutes les features sont constantes ou vides.")

        train_counts = {
            int(row["label"]): int(row["count"])
            for row in train_df.groupBy("label").count().collect()
        }
        test_counts = {
            int(row["label"]): int(row["count"])
            for row in test_df.groupBy("label").count().collect()
        }
        train_rows = sum(train_counts.values())
        test_rows = sum(test_counts.values())
        weighted_train, class_weights = add_class_weights(train_df)
        weighted_train = weighted_train.cache()
        test_df = test_df.cache()
        weighted_train.count()
        test_df.count()

        configurations = [
            {"run_name": "rf_baseline", "numTrees": 30, "maxDepth": 8, "weighted": False},
            {"run_name": "rf_tuned", "numTrees": 50, "maxDepth": 12, "weighted": False},
            {"run_name": "rf_weighted", "numTrees": 50, "maxDepth": 12, "weighted": True},
        ]
        if selected_runs:
            unknown_runs = set(selected_runs) - {item["run_name"] for item in configurations}
            if unknown_runs:
                raise ValueError(f"Runs inconnus : {sorted(unknown_runs)}")
            configurations = [
                item for item in configurations if item["run_name"] in selected_runs
            ]
        results = []
        best_result = None
        best_model = None

        for config in configurations:
            run_name = config["run_name"]
            weight_col = "classWeight" if config["weighted"] else None
            pipeline = build_rf_pipeline(
                feature_cols=features,
                num_trees=config["numTrees"],
                max_depth=config["maxDepth"],
                weight_col=weight_col,
            )
            print(f"\n=== Run MLflow : {run_name} ===", flush=True)
            with mlflow.start_run(run_name=run_name) as run:
                started = time.perf_counter()
                model = pipeline.fit(weighted_train)
                train_seconds = time.perf_counter() - started
                predictions = model.transform(test_df)
                metrics = evaluate_binary_predictions(predictions)
                params = {
                    "model_type": "Spark_RandomForestClassifier",
                    "numTrees": config["numTrees"],
                    "maxDepth": config["maxDepth"],
                    "maxBins": 32,
                    "featureSubsetStrategy": "sqrt",
                    "use_class_weights": config["weighted"],
                    "n_features": len(features),
                    "train_rows": train_rows,
                    "test_rows": test_rows,
                    "train_label_counts": json.dumps(train_counts, sort_keys=True),
                    "test_label_counts": json.dumps(test_counts, sort_keys=True),
                    "seed": SEED,
                }
                if config["weighted"]:
                    params["weight_benign_0"] = class_weights["weight_0"]
                    params["weight_attack_1"] = class_weights["weight_1"]
                mlflow.log_params(params)
                mlflow.log_metrics(
                    {
                        key: value
                        for key, value in metrics.items()
                        if isinstance(value, (int, float))
                    }
                    | {"train_time_sec": train_seconds}
                )
                mlflow.set_tags(
                    {
                        "dataset": "CIC-IDS-2017 prepared JSONL",
                        "split_seed": str(SEED),
                        "feature_source": "streaming.NUMERIC_FEATURE_COLUMNS",
                    }
                )

                cm = metrics["confusion_matrix"]
                cm_path = OUTPUTS_DIR / f"confusion_matrix_{run_name}.png"
                importance_png = OUTPUTS_DIR / f"feature_importance_{run_name}.png"
                importance_json = OUTPUTS_DIR / f"feature_importance_{run_name}.json"
                metrics_path = OUTPUTS_DIR / f"metrics_{run_name}.json"
                save_confusion_matrix_plot(cm, f"Matrice de confusion — {run_name}", cm_path)
                save_feature_importance_plot(
                    model, features, importance_png, importance_json
                )
                payload = {
                    "run_id": run.info.run_id,
                    "run_name": run_name,
                    "params": params,
                    "metrics": metrics,
                    "train_time_sec": round(train_seconds, 2),
                }
                metrics_path.write_text(
                    json.dumps(payload, indent=2, ensure_ascii=False),
                    encoding="utf-8",
                )
                for artifact in (cm_path, importance_png, importance_json, metrics_path):
                    mlflow.log_artifact(str(artifact), artifact_path="evaluation")

                with tempfile.TemporaryDirectory(
                    prefix=f"{run_name}_",
                    dir=ML_ROOT,
                ) as dfs_tmpdir:
                    mlflow.spark.log_model(
                        model,
                        artifact_path="rf",
                        dfs_tmpdir=dfs_tmpdir,
                    )
                print(
                    f"accuracy={metrics['accuracy']:.4f}, "
                    f"F1_attack={metrics['f1_attack']:.4f}, "
                    f"ROC_AUC={metrics['roc_auc']:.4f}",
                    flush=True,
                )

                results.append(payload)
                if best_result is None or metrics["f1_attack"] > best_result["metrics"]["f1_attack"]:
                    best_result = payload
                    best_model = model

        if best_result is None or best_model is None:
            raise RuntimeError("Aucun modèle n'a été entraîné.")

        best_model_path = MODELS_DIR / "best_rf_pipeline"
        best_model.write().overwrite().save(str(best_model_path))
        metadata = {
            "best_run_name": best_result["run_name"],
            "best_run_id": best_result["run_id"],
            "model_path": str(best_model_path),
            "source_files": [path.name for path in sorted(DATA_RAW_DIR.glob("*.jsonl"))],
            "selected_features": features,
            "dropped_constant_columns": constant_columns,
            "best_metrics": best_result["metrics"],
            "best_params": best_result["params"],
        }
        (MODELS_DIR / "model_metadata.json").write_text(
            json.dumps(metadata, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        (OUTPUTS_DIR / "experiments_comparison.json").write_text(
            json.dumps(results, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        print(
            f"Meilleur modèle : {best_result['run_name']} "
            f"(F1_attack={best_result['metrics']['f1_attack']:.4f}) -> {best_model_path}",
            flush=True,
        )
        return metadata
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Entraînement Spark MLlib suivi par MLflow")
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="Reconstruire les Parquet et les splits depuis les JSONL préparés.",
    )
    parser.add_argument(
        "--max-rows",
        type=int,
        help="Borne l'essai à un échantillon équilibré et utilise un cache séparé.",
    )
    parser.add_argument(
        "--runs",
        nargs="+",
        choices=["rf_baseline", "rf_tuned", "rf_weighted"],
        help="Configurations à exécuter (par défaut : les trois).",
    )
    args = parser.parse_args()
    run_training_experiments(
        rebuild_split=args.rebuild,
        max_rows=args.max_rows,
        selected_runs=args.runs,
    )


if __name__ == "__main__":
    main()
