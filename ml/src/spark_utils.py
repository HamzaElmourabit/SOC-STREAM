"""Shared Spark and MLflow paths for the optional local ML workflow."""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ML_ROOT = PROJECT_ROOT / "ml"
DATA_RAW_DIR = PROJECT_ROOT / "data" / "samples"
DATA_PROCESSED_DIR = ML_ROOT / "data" / "processed"
MODELS_DIR = ML_ROOT / "models"
OUTPUTS_DIR = ML_ROOT / "outputs"
ARTIFACTS_DIR = ML_ROOT / "artifacts"

load_dotenv(PROJECT_ROOT / ".env")
MLFLOW_TRACKING_URI = os.getenv(
    "MLFLOW_TRACKING_URI",
    f"sqlite:///{(ML_ROOT / 'mlflow.db').as_posix()}",
)


def create_spark_session(app_name: str = "SOC-STREAM-ML", driver_memory: str = "2g"):
    """Start the project's bounded local Spark session with its Windows setup."""
    from pyspark.sql import SparkSession

    from streaming.stream_processor import configure_hadoop, configure_java, configure_python

    configure_python()
    configure_java()
    configure_hadoop()

    spark = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("ML_SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
