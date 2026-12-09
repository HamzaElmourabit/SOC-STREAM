"""Utilitaires de configuration pour Spark et MLflow sur Windows."""

import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
HADOOP_HOME_DIR = PROJECT_ROOT / "hadoop" / "hadoop-3.5.0"
DATA_RAW_DIR = PROJECT_ROOT / "data" / "raw"
DATA_PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"
MODELS_DIR = PROJECT_ROOT / "models"
OUTPUTS_DIR = PROJECT_ROOT / "outputs"
MLFLOW_TRACKING_URI = f"sqlite:///{(PROJECT_ROOT / 'mlflow.db').as_posix()}"


def configure_windows_spark_env() -> None:
    """Configure les variables d'environnement Python et Hadoop pour PySpark sous Windows."""
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    if HADOOP_HOME_DIR.exists():
        hadoop_home = str(HADOOP_HOME_DIR)
        hadoop_bin = str(HADOOP_HOME_DIR / "bin")
        os.environ["HADOOP_HOME"] = hadoop_home
        os.environ["hadoop.home.dir"] = hadoop_home
        current_path = os.environ.get("PATH", "")
        if hadoop_bin not in current_path:
            os.environ["PATH"] = hadoop_bin + os.pathsep + current_path


def create_spark_session(
    app_name: str = "CIC-IDS-2017-RF",
    driver_memory: str = "4g",
    master: str = "local[*]",
) -> SparkSession:
    """Crée une SparkSession configurée pour l'exécution locale du projet."""
    configure_windows_spark_env()
    spark = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
