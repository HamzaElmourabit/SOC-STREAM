"""Étape 5 : Calcul des métriques de classification binaire, matrice de confusion et graphiques."""

import json
from pathlib import Path
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import seaborn as sns
from pyspark.ml import PipelineModel
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def evaluate_binary_predictions(predictions: DataFrame) -> dict:
    """Calcule Accuracy, Precision, Recall, F1-score, ROC-AUC, PR-AUC et la matrice de confusion."""
    cm_rows = (
        predictions.groupBy("label", "prediction")
        .count()
        .collect()
    )
    cm = {(0.0, 0.0): 0, (0.0, 1.0): 0, (1.0, 0.0): 0, (1.0, 1.0): 0}
    for row in cm_rows:
        cm[(float(row["label"]), float(row["prediction"]))] = int(row["count"])

    tn = cm[(0.0, 0.0)]
    fp = cm[(0.0, 1.0)]
    fn = cm[(1.0, 0.0)]
    tp = cm[(1.0, 1.0)]
    total = tn + fp + fn + tp

    accuracy = (tp + tn) / total if total else 0.0
    precision_attack = tp / (tp + fp) if (tp + fp) else 0.0
    recall_attack = tp / (tp + fn) if (tp + fn) else 0.0
    f1_attack = (
        2 * precision_attack * recall_attack / (precision_attack + recall_attack)
        if (precision_attack + recall_attack)
        else 0.0
    )

    precision_benign = tn / (tn + fn) if (tn + fn) else 0.0
    recall_benign = tn / (tn + fp) if (tn + fp) else 0.0
    f1_benign = (
        2 * precision_benign * recall_benign / (precision_benign + recall_benign)
        if (precision_benign + recall_benign)
        else 0.0
    )

    support_0 = tn + fp
    support_1 = tp + fn
    f1_weighted = (
        (support_0 * f1_benign + support_1 * f1_attack) / total if total else 0.0
    )

    roc_eval = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    pr_eval = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
    )
    roc_auc = float(roc_eval.evaluate(predictions))
    pr_auc = float(pr_eval.evaluate(predictions))

    return {
        "accuracy": accuracy,
        "precision_attack": precision_attack,
        "recall_attack": recall_attack,
        "f1_attack": f1_attack,
        "precision_benign": precision_benign,
        "recall_benign": recall_benign,
        "f1_benign": f1_benign,
        "f1_weighted": f1_weighted,
        "roc_auc": roc_auc,
        "pr_auc": pr_auc,
        "confusion_matrix": {"tn": tn, "fp": fp, "fn": fn, "tp": tp},
        "total_test_samples": total,
    }


def save_confusion_matrix_plot(
    cm: dict[str, int], title: str, output_path: Path
) -> Path:
    """Génère et sauvegarde l'image PNG de la matrice de confusion."""
    matrix = np.array([[cm["tn"], cm["fp"]], [cm["fn"], cm["tp"]]], dtype=np.int64)
    row_sums = matrix.sum(axis=1, keepdims=True)
    pct = np.divide(matrix, row_sums, out=np.zeros_like(matrix, dtype=float), where=row_sums != 0) * 100

    annot = np.array(
        [
            [f"{matrix[i, j]:,}\n({pct[i, j]:.2f}%)" for j in range(2)]
            for i in range(2)
        ]
    )

    fig, ax = plt.subplots(figsize=(6.5, 5.2))
    sns.heatmap(
        matrix,
        annot=annot,
        fmt="",
        cmap="Blues",
        cbar=True,
        xticklabels=["Prédit: BENIGN (0)", "Prédit: ATTACK (1)"],
        yticklabels=["Réel: BENIGN (0)", "Réel: ATTACK (1)"],
        ax=ax,
    )
    ax.set_title(title, fontsize=12, fontweight="bold", pad=12)
    ax.set_xlabel("Prédiction du modèle")
    ax.set_ylabel("Classe réelle")
    plt.tight_layout()
    fig.savefig(output_path, dpi=150)
    plt.close(fig)
    return output_path


def save_feature_importance_plot(
    pipeline_model: PipelineModel,
    feature_names: list[str],
    output_png: Path,
    output_json: Path,
    top_n: int = 20,
) -> list[dict]:
    """Extrait et sauvegarde les top_n features les plus importantes du Random Forest."""
    rf_model = pipeline_model.stages[-1]
    importances = rf_model.featureImportances.toArray()
    ranked = sorted(
        [
            {"feature": name, "importance": float(score)}
            for name, score in zip(feature_names, importances)
        ],
        key=lambda x: x["importance"],
        reverse=True,
    )
    output_json.write_text(json.dumps(ranked, indent=2, ensure_ascii=False), encoding="utf-8")

    top_items = ranked[:top_n][::-1]
    fig, ax = plt.subplots(figsize=(8.5, 6.5))
    ax.barh(
        [x["feature"] for x in top_items],
        [x["importance"] for x in top_items],
        color="#2563eb",
    )
    ax.set_title(f"Top {top_n} Features - Spark Random Forest (CIC-IDS-2017)", fontweight="bold")
    ax.set_xlabel("Importance (Gini)")
    plt.tight_layout()
    fig.savefig(output_png, dpi=150)
    plt.close(fig)
    return ranked
