# CIC-IDS-2017 — Détection d'intrusions réseau avec Spark MLlib & MLflow

Projet de classification binaire (`BENIGN = 0` / `ATTACK = 1`) sur le dataset **CIC-IDS-2017** avec **PySpark MLlib (Random Forest)** et suivi d'expériences via **MLflow**.

## Structure du projet

```text
cic-ids-2017-spark-mlflow/
├── data/
│   ├── raw/          # Fichiers CSV extraits de MachineLearningCSV.zip
│   └── processed/    # Parquet nettoyé et splits train/test
├── models/           # PipelineModel Spark sauvegardé (best_rf_pipeline) + métadonnées
├── outputs/          # Résumé EDA, métriques JSON, matrices de confusion et feature importances
├── src/
│   ├── spark_utils.py    # Configuration Spark + Hadoop/Winutils sous Windows
│   ├── explore.py        # Audit qualité (classes, NaN/Inf, colonnes constantes, doublons)
│   ├── preprocessing.py  # Nettoyage stateless, feature engineering réseau, split stratifié
│   ├── evaluate.py       # Precision, Recall, F1, ROC-AUC, PR-AUC, matrice de confusion
│   ├── train.py          # Entraînement Random Forest + suivi MLflow
│   └── predict.py        # Prédiction sur de nouveaux flux CSV
├── mlflow.db         # Base SQLite locale des expériences MLflow
├── requirements.txt
└── README.md
```

## Utilisation

Activer l'environnement virtuel :

```powershell
.\.venv\Scripts\Activate.ps1
```

1. **Exploration et audit du dataset** :
   ```powershell
   python src\explore.py
   ```
2. **Entraînement Random Forest & suivi MLflow** :
   ```powershell
   python src\train.py
   ```
3. **Visualiser les expériences dans MLflow UI** :
   ```powershell
   mlflow ui --backend-store-uri sqlite:///mlflow.db
   ```
4. **Prédire sur de nouveaux flux réseau** :
   ```powershell
   python src\predict.py --input data\raw\Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv --output outputs\predictions.csv
   ```
