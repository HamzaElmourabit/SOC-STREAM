"""Binary classification metrics and evaluation visualizations."""

from __future__ import annotations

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


def evaluate_binary_predictions(predictions: DataFrame) -> dict:
    """Calculate attack-focused classification metrics and confusion counts."""
    rows = predictions.groupBy("label", "prediction").count().collect()
    confusion = {(y, p): 0 for y in (0.0, 1.0) for p in (0.0, 1.0)}
    for row in rows:
        confusion[(float(row["label"]), float(row["prediction"]))] = int(row["count"])

    tn = confusion[(0.0, 0.0)]
    fp = confusion[(0.0, 1.0)]
    fn = confusion[(1.0, 0.0)]
    tp = confusion[(1.0, 1.0)]
    total = tn + fp + fn + tp
    accuracy = (tn + tp) / total if total else 0.0
    precision_attack = tp / (tp + fp) if tp + fp else 0.0
    recall_attack = tp / (tp + fn) if tp + fn else 0.0
    f1_attack = (
        2 * precision_attack * recall_attack / (precision_attack + recall_attack)
        if precision_attack + recall_attack
        else 0.0
    )
    precision_benign = tn / (tn + fn) if tn + fn else 0.0
    recall_benign = tn / (tn + fp) if tn + fp else 0.0
    f1_benign = (
        2 * precision_benign * recall_benign / (precision_benign + recall_benign)
        if precision_benign + recall_benign
        else 0.0
    )
    f1_weighted = (
        ((tn + fp) * f1_benign + (tp + fn) * f1_attack) / total if total else 0.0
    )

    roc_auc = float(
        BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
        ).evaluate(predictions)
    )
    pr_auc = float(
        BinaryClassificationEvaluator(
            labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR"
        ).evaluate(predictions)
    )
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


def save_confusion_matrix_plot(cm: dict[str, int], title: str, output_path: Path) -> Path:
    matrix = np.array([[cm["tn"], cm["fp"]], [cm["fn"], cm["tp"]]], dtype=np.int64)
    row_sums = matrix.sum(axis=1, keepdims=True)
    percentages = np.divide(
        matrix,
        row_sums,
        out=np.zeros_like(matrix, dtype=float),
        where=row_sums != 0,
    ) * 100
    annotations = np.array(
        [[f"{matrix[i, j]:,}\n({percentages[i, j]:.2f}%)" for j in range(2)] for i in range(2)]
    )
    fig, ax = plt.subplots(figsize=(6.5, 5.2))
    sns.heatmap(
        matrix,
        annot=annotations,
        fmt="",
        cmap="Blues",
        xticklabels=["Prédit: BENIGN (0)", "Prédit: ATTACK (1)"],
        yticklabels=["Réel: BENIGN (0)", "Réel: ATTACK (1)"],
        ax=ax,
    )
    ax.set_title(title, fontsize=12, fontweight="bold", pad=12)
    ax.set_xlabel("Prédiction du modèle")
    ax.set_ylabel("Classe réelle")
    fig.tight_layout()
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
    rf_model = pipeline_model.stages[-1]
    ranked = sorted(
        [
            {"feature": name, "importance": float(score)}
            for name, score in zip(feature_names, rf_model.featureImportances.toArray())
        ],
        key=lambda item: item["importance"],
        reverse=True,
    )
    output_json.write_text(json.dumps(ranked, indent=2), encoding="utf-8")
    top_items = ranked[:top_n][::-1]
    fig, ax = plt.subplots(figsize=(8.5, 6.5))
    ax.barh([item["feature"] for item in top_items], [item["importance"] for item in top_items])
    ax.set_title(f"Top {top_n} features — Spark Random Forest", fontweight="bold")
    ax.set_xlabel("Importance (Gini)")
    fig.tight_layout()
    fig.savefig(output_png, dpi=150)
    plt.close(fig)
    return ranked
