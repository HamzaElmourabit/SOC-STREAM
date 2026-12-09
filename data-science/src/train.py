"""Étape 4 & 5 : Entraînement Spark MLlib Random Forest sans fuite de données et suivi MLflow."""

import json
import os
import sys
import tempfile
import time
from pathlib import Path

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")

import mlflow
import mlflow.spark
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.sql import DataFrame

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.evaluate import (
    evaluate_binary_predictions,
    save_confusion_matrix_plot,
    save_feature_importance_plot,
)
from src.explore import load_and_parse_csvs
from src.preprocessing import (
    add_class_weights,
    apply_stateless_preprocessing,
    find_constant_columns,
    stratified_train_test_split,
)
from src.spark_utils import (
    DATA_PROCESSED_DIR,
    MLFLOW_TRACKING_URI,
    MODELS_DIR,
    OUTPUTS_DIR,
    PROJECT_ROOT,
    create_spark_session,
)

EXPERIMENT_NAME = "CIC-IDS-2017-Binary-RandomForest"
SEED = 42


def prepare_train_test_datasets(spark, rebuild: bool = False) -> tuple[DataFrame, DataFrame]:
    """
    Prépare et met en cache les splits Train/Test dédupliqués (80/20 stratifié) sans fuite de données.
    """
    train_path = DATA_PROCESSED_DIR / "train.parquet"
    test_path = DATA_PROCESSED_DIR / "test.parquet"

    if train_path.exists() and test_path.exists() and not rebuild:
        print("Chargement des splits train/test existants...", flush=True)
        return spark.read.parquet(str(train_path)), spark.read.parquet(str(test_path))

    parsed_path = DATA_PROCESSED_DIR / "cicids2017_parsed.parquet"
    if parsed_path.exists():
        df_raw = spark.read.parquet(str(parsed_path))
    else:
        df_raw = load_and_parse_csvs(spark)

    print("Prétraitement stateless + déduplication avant split...", flush=True)
    df_clean = apply_stateless_preprocessing(df_raw, include_label=True).dropDuplicates()
    train_df, test_df = stratified_train_test_split(df_clean, train_ratio=0.8, seed=SEED)

    DATA_PROCESSED_DIR.mkdir(parents=True, exist_ok=True)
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
    """Construit le Pipeline Spark (Imputer médiane -> VectorAssembler -> RandomForestClassifier)."""
    imputed_cols = [f"{c}__imp" for c in feature_cols]
    imputer = Imputer(inputCols=feature_cols, outputCols=imputed_cols, strategy="median")
    assembler = VectorAssembler(
        inputCols=imputed_cols, outputCol="features", handleInvalid="error"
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

    rf = RandomForestClassifier(**rf_kwargs)
    return Pipeline(stages=[imputer, assembler, rf])


def run_training_experiments(rebuild_split: bool = False) -> dict:
    """Exécute les expériences Random Forest suivies par MLflow et sauvegarde le meilleur modèle."""
    MODELS_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    if mlflow.get_experiment_by_name(EXPERIMENT_NAME) is None:
        mlflow.create_experiment(
            EXPERIMENT_NAME,
            artifact_location=(PROJECT_ROOT / "mla").as_uri(),
        )
    mlflow.set_experiment(EXPERIMENT_NAME)

    spark = create_spark_session("CIC-IDS-2017-Train-RF", driver_memory="6g")

    try:
        train_df, test_df = prepare_train_test_datasets(spark, rebuild=rebuild_split)

        all_candidate_cols = [c for c in train_df.columns if c != "label"]
        print("Détection des colonnes constantes uniquement sur train_df...", flush=True)
        constant_cols = find_constant_columns(train_df, all_candidate_cols)
        selected_features = [c for c in all_candidate_cols if c not in constant_cols]

        train_counts = {
            int(r["label"]): int(r["count"])
            for r in train_df.groupBy("label").count().collect()
        }
        test_counts = {
            int(r["label"]): int(r["count"])
            for r in test_df.groupBy("label").count().collect()
        }
        train_rows = sum(train_counts.values())
        test_rows = sum(test_counts.values())
        print(
            f"Train : {train_rows:,} lignes ({train_counts}) | Test : {test_rows:,} lignes ({test_counts})",
            flush=True,
        )
        print(
            f"Features retenues : {len(selected_features)} (exclues constantes sur train : {len(constant_cols)})",
            flush=True,
        )

        # Ajout des poids de classes calculés uniquement sur train_df
        weighted_train_df, class_weights = add_class_weights(train_df)
        weighted_train_df = weighted_train_df.cache()
        test_df = test_df.cache()
        weighted_train_df.count()
        test_df.count()

        configs = [
            {
                "run_name": "rf_baseline",
                "numTrees": 30,
                "maxDepth": 8,
                "maxBins": 32,
                "use_class_weights": False,
            },
            {
                "run_name": "rf_tuned",
                "numTrees": 50,
                "maxDepth": 12,
                "maxBins": 32,
                "use_class_weights": False,
            },
            {
                "run_name": "rf_weighted",
                "numTrees": 50,
                "maxDepth": 12,
                "maxBins": 32,
                "use_class_weights": True,
            },
        ]

        results = []
        best_result = None
        best_model = None

        dfs_tmp_base = PROJECT_ROOT / ".spark_mlflow_tmp"
        dfs_tmp_base.mkdir(parents=True, exist_ok=True)

        for cfg in configs:
            run_name = cfg["run_name"]
            print(f"\n=== Entraînement MLflow run : {run_name} ===", flush=True)
            weight_col = "classWeight" if cfg["use_class_weights"] else None

            pipeline = build_rf_pipeline(
                feature_cols=selected_features,
                num_trees=cfg["numTrees"],
                max_depth=cfg["maxDepth"],
                max_bins=cfg["maxBins"],
                weight_col=weight_col,
            )

            with mlflow.start_run(run_name=run_name) as run:
                t0 = time.perf_counter()
                pipeline_model = pipeline.fit(weighted_train_df)
                train_time = time.perf_counter() - t0

                predictions = pipeline_model.transform(test_df)
                metrics = evaluate_binary_predictions(predictions)

                params = {
                    "model_type": "Spark_RandomForestClassifier",
                    "numTrees": cfg["numTrees"],
                    "maxDepth": cfg["maxDepth"],
                    "maxBins": cfg["maxBins"],
                    "featureSubsetStrategy": "sqrt",
                    "use_class_weights": cfg["use_class_weights"],
                    "n_features": len(selected_features),
                    "train_rows": train_rows,
                    "test_rows": test_rows,
                    "seed": SEED,
                }
                if cfg["use_class_weights"]:
                    params["weight_benign_0"] = round(class_weights["weight_0"], 4)
                    params["weight_attack_1"] = round(class_weights["weight_1"], 4)
                mlflow.log_params(params)

                cm = metrics["confusion_matrix"]
                mlflow.log_metrics(
                    {
                        "accuracy": metrics["accuracy"],
                        "precision_attack": metrics["precision_attack"],
                        "recall_attack": metrics["recall_attack"],
                        "f1_attack": metrics["f1_attack"],
                        "f1_weighted": metrics["f1_weighted"],
                        "roc_auc": metrics["roc_auc"],
                        "pr_auc": metrics["pr_auc"],
                        "tn": cm["tn"],
                        "fp": cm["fp"],
                        "fn": cm["fn"],
                        "tp": cm["tp"],
                        "train_time_sec": train_time,
                    }
                )

                # Artefacts : matrice de confusion, feature importances, JSON métriques
                cm_png = OUTPUTS_DIR / f"confusion_matrix_{run_name}.png"
                save_confusion_matrix_plot(
                    cm, f"Matrice de confusion — {run_name}", cm_png
                )

                fi_png = OUTPUTS_DIR / f"feature_importance_{run_name}.png"
                fi_json = OUTPUTS_DIR / f"feature_importance_{run_name}.json"
                save_feature_importance_plot(
                    pipeline_model, selected_features, fi_png, fi_json, top_n=20
                )

                metrics_json = OUTPUTS_DIR / f"metrics_{run_name}.json"
                metrics_payload = {
                    "run_id": run.info.run_id,
                    "run_name": run_name,
                    "params": params,
                    "metrics": metrics,
                    "train_time_sec": round(train_time, 2),
                }
                metrics_json.write_text(
                    json.dumps(metrics_payload, indent=2, ensure_ascii=False),
                    encoding="utf-8",
                )

                mlflow.log_artifact(str(cm_png), artifact_path="evaluation")
                mlflow.log_artifact(str(fi_png), artifact_path="evaluation")
                mlflow.log_artifact(str(fi_json), artifact_path="evaluation")
                mlflow.log_artifact(str(metrics_json), artifact_path="evaluation")

                run_dfs_tmp = tempfile.mkdtemp(dir=str(dfs_tmp_base))
                mlflow.spark.log_model(
                    pipeline_model,
                    artifact_path="rf",
                    dfs_tmpdir=run_dfs_tmp,
                )

                print(
                    f"  Accuracy={metrics['accuracy']:.4f} | Precision={metrics['precision_attack']:.4f} | "
                    f"Recall={metrics['recall_attack']:.4f} | F1={metrics['f1_attack']:.4f} | "
                    f"ROC-AUC={metrics['roc_auc']:.4f} | Temps={train_time:.1f}s",
                    flush=True,
                )
                print(
                    f"  Confusion Matrix -> TN={cm['tn']:,}, FP={cm['fp']:,}, FN={cm['fn']:,}, TP={cm['tp']:,}",
                    flush=True,
                )

                results.append(metrics_payload)
                if best_result is None or metrics["f1_attack"] > best_result["metrics"]["f1_attack"]:
                    best_result = metrics_payload
                    best_model = pipeline_model

        # Sauvegarde du meilleur modèle Spark PipelineModel sur disque
        best_model_dir = MODELS_DIR / "best_rf_pipeline"
        best_model.write().overwrite().save(str(best_model_dir))

        metadata = {
            "best_run_name": best_result["run_name"],
            "best_run_id": best_result["run_id"],
            "model_path": str(best_model_dir),
            "selected_features": selected_features,
            "dropped_constant_columns": constant_cols,
            "best_metrics": best_result["metrics"],
            "best_params": best_result["params"],
        }
        (MODELS_DIR / "model_metadata.json").write_text(
            json.dumps(metadata, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        (OUTPUTS_DIR / "experiments_comparison.json").write_text(
            json.dumps(results, indent=2, ensure_ascii=False), encoding="utf-8"
        )

        print(
            f"\nMeilleur modèle sauvegardé : {best_result['run_name']} "
            f"(F1={best_result['metrics']['f1_attack']:.4f}) -> {best_model_dir}",
            flush=True,
        )
        return metadata
    finally:
        spark.stop()


if __name__ == "__main__":
    rebuild = "--rebuild" in sys.argv
    run_training_experiments(rebuild_split=rebuild)
