# MLlib et MLflow

Ce module reprend le flux de classification Random Forest du dossier upstream [`data-science`](https://github.com/HamzaElmourabit/SOC-STREAM/tree/main/data-science), en l'adaptant au projet SOC-STREAM : il lit les événements JSONL préparés dans `data/samples`, réutilise `NUMERIC_FEATURE_COLUMNS` du pipeline de streaming et stocke ses artefacts sous `ml/`.

Le code source du dépôt upstream est consulté à la révision `e62d352515911db85eb712baf76681fb54949609`. Les données brutes, bases MLflow, modèles exportés et dossiers `mla` générés ne sont pas importés.

## Dépendances optionnelles

Depuis la racine du projet, dans l'environnement virtuel existant :

```powershell
python -m pip install -r ml\requirements.txt
```

PySpark, pandas, NumPy et python-dotenv viennent de `requirements.txt` à la racine. MLflow utilise par défaut une base SQLite locale `ml/mlflow.db`; les métriques, figures et modèles restent sous `ml/outputs`, `ml/models` et `ml/artifacts`.

## Exploration et entraînement

Les fichiers `*.jsonl` préparés dans `data/samples` servent d'entrée au modèle. Ils sont ignorés par Git et doivent déjà être présents localement.

```powershell
python -m ml.src.explore
python -m ml.src.train
```

L'entraînement prépare un split stratifié train/test, ajuste les valeurs manquantes avec un Imputer appris sur train, puis compare trois Random Forest. Il journalise dans MLflow les paramètres, les métriques de classification, les matrices de confusion, les importances de features et les pipelines Spark. `--rebuild` reconstruit les Parquet et les splits depuis les JSONL.

Pour valider le flux sans lancer les trois expériences complètes, l'entraînement accepte un échantillon équilibré et un seul run. Les splits bornés sont conservés dans un sous-dossier dédié :

```powershell
python -m ml.src.train --max-rows 1000 --runs rf_baseline --rebuild
```

`--max-rows` est réparti entre BENIGN et ATTACK ; il ne sert qu'à vérifier le fonctionnement du pipeline et ne produit pas une mesure de performance représentative. Lors du scoring, `event_id` est conservé dans les résultats.

## MLflow UI et prédictions

Dans un autre terminal :

```powershell
python -m mlflow ui --backend-store-uri sqlite:///ml/mlflow.db --host 127.0.0.1 --port 5000 --workers 1 --uvicorn-opts "--ws none"
```

Ouvre <http://localhost:5000>. Pour scorer un fichier après avoir entraîné le modèle :

```powershell
python -m ml.src.predict --input data\samples\Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.jsonl --output ml\outputs\predictions.csv
```

## Validation effectuee

Les trois configurations ont ete entrainees sur l'ensemble local de 26 720 evenements, avec 20 714 lignes pour l'entrainement et 5 012 pour le test. Les runs MLflow sont `FINISHED` et contiennent les artefacts `rf` et `evaluation :

| Run | Accuracy | F1 attaque | ROC-AUC |
| --- | ---: | ---: | ---: |
| `rf_baseline` | 0.9868 | 0.9825 | 0.9993 |
| `rf_tuned` | 0.9940 | 0.9921 | 0.9995 |
| `rf_weighted` | 0.9942 | 0.9924 | 0.9996 |

Le meilleur modele, `rf_weighted`, est sauvegarde dans `ml/models/best_rf_pipeline` et son identifiant de run est conserve dans `ml/models/model_metadata.json`. Ces scores mesurent le split local de ce jeu de donnees ; ils ne constituent pas une validation sur des donnees externes.

Le chargement du modele final et le scoring d'un JSONL de six lignes ont aussi ete valides ; les six `event_id` sont presents dans `ml/outputs/predict_full_model.csv`. L'environnement utilise pendant les executions etait MLflow 3.14.0 et PySpark 4.1.1, alors que les versions declarees dans les fichiers de dependances sont plus recentes. MLflow a averti qu'il n'a pas pu inferer l'environnement Python complet du modele et a journalise le repli `pyspark==4.1.1` ; la reproductibilite avec les versions epinglees reste a confirmer.
