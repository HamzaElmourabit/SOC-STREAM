"""Read-only access to dashboard snapshots and Great Expectations reports."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st


ROOT = Path(__file__).resolve().parents[1]
GOLD_PATH = Path(os.getenv("SOC_DASHBOARD_DATA", str(ROOT / "data" / "gold_summary.csv")))
REPORTS_DIR = Path(os.getenv("SOC_QUALITY_REPORTS", str(ROOT.parent / "data_quality" / "reports")))
ML_OUTPUTS_DIR = Path(os.getenv("SOC_ML_OUTPUTS", str(ROOT.parent / "ml" / "outputs")))


@st.cache_data(ttl=10, max_entries=8, show_spinner=False)
def load_gold(path: str, modified: float) -> tuple[pd.DataFrame, str | None]:
    del modified  # The mtime is a cache key so the Airflow export is picked up quickly.
    file_path = Path(path)
    if not file_path.is_file():
        return pd.DataFrame(), "Le fichier de synthèse Gold n’a pas encore été publié."
    try:
        dataframe = pd.read_csv(file_path)
    except (OSError, UnicodeDecodeError, pd.errors.ParserError, pd.errors.EmptyDataError) as error:
        return pd.DataFrame(), f"Le fichier Gold est illisible : {error}"

    required = {
        "window_start", "window_end", "Label", "event_count",
        "attack_count", "benign_count",
    }
    missing = sorted(required.difference(dataframe.columns))
    if missing:
        return pd.DataFrame(), "Colonnes manquantes dans l’export Gold : " + ", ".join(missing)
    if dataframe.empty:
        return dataframe, "L’export Gold existe, mais ne contient aucune ligne."

    for column in ("window_start", "window_end"):
        dataframe[column] = pd.to_datetime(dataframe[column], errors="coerce", utc=True)
    for column in ("event_count", "attack_count", "benign_count"):
        dataframe[column] = pd.to_numeric(dataframe[column], errors="coerce")
    if dataframe[["event_count", "attack_count", "benign_count"]].isna().any().any():
        return pd.DataFrame(), "L’export Gold contient des compteurs non numériques."
    return dataframe, None


@st.cache_data(ttl=30, max_entries=16, show_spinner=False)
def read_validation_report(path_string: str, modified: float) -> tuple[pd.DataFrame, str | None]:
    del modified
    path = Path(path_string)
    if not path.is_file():
        return pd.DataFrame(columns=["check", "column", "success", "unexpected_count"]), None
    try:
        dataframe = pd.read_csv(path)
    except (OSError, UnicodeDecodeError, pd.errors.ParserError, pd.errors.EmptyDataError) as error:
        return pd.DataFrame(), f"Rapport illisible : {error}"
    if dataframe.empty and not len(dataframe.columns):
        return pd.DataFrame(), "Le rapport est vide."
    if "success" in dataframe:
        dataframe["success"] = dataframe["success"].astype(str).str.strip().str.lower().isin(
            {"true", "1", "yes"}
        )
    else:
        return pd.DataFrame(), "Colonne ‘success’ absente du rapport."
    if "unexpected_count" in dataframe:
        dataframe["unexpected_count"] = pd.to_numeric(
            dataframe["unexpected_count"], errors="coerce"
        ).fillna(0).astype(int)
    return dataframe, None


def read_ml_runs(path: Path | None = None) -> list[dict]:
    source = path or ML_OUTPUTS_DIR / "experiments_comparison.json"
    if not source.is_file():
        return []
    try:
        content = json.loads(source.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    return content if isinstance(content, list) else []

