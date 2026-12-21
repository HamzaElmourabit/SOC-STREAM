# SOC-STREAM

## Big Data Network Intrusion Detection Platform

SOC-STREAM est une plateforme Big Data de détection d'intrusions réseau basée sur le dataset CIC-IDS2017. Elle vise à traiter des événements réseau, distinguer le trafic **BENIGN** du trafic **ATTACK**, produire des indicateurs et présenter les résultats dans un dashboard.

## Architecture

Le projet adopte une **architecture Kappa** organisée selon les couches Medallion **Bronze, Silver et Gold**.

Le schéma détaillé, les responsabilités des composants, les flux de données, les choix techniques et les limites sont documentés ici :

➡️ **[Consulter l'architecture technique SOC-STREAM](docs/architecture.md)**

Vue synthétique :

```text
CIC-IDS2017 (CSV)
       |
Préparation des JSONL
       |                              |
Python Producer                     NiFi
       |                              |
Kafka: network-events       Kafka: nifi-network-events
       \                              /
        \-- topic configuré pour Spark
                       |
           Spark Structured Streaming
       |
MinIO + Apache Iceberg
  Bronze -> Silver -> Gold
                 |
          +------+------+
          |             |
      Spark SQL      Spark MLlib
          |          Random Forest
          |             |
          +------ PostgreSQL
                     |
              Streamlit Dashboard
                     |
              Grafana Monitoring

Transversal : Great Expectations, Airflow, MLflow,
catalogue de métadonnées et gouvernance/RGPD.
```

## Technologies prévues

- Python, Apache Kafka et Apache NiFi pour l'ingestion
- Apache Spark Structured Streaming et Spark SQL
- MinIO et Apache Iceberg pour le Lakehouse
- Great Expectations pour la qualité des données
- Spark MLlib pour la classification BENIGN / ATTACK
- Airflow pour l'orchestration et MLflow pour le suivi des expériences
- PostgreSQL pour les prédictions et alertes
- Streamlit pour le dashboard et Grafana pour le monitoring
- Docker Compose pour le déploiement local

## Dataset

- **Source :** CIC-IDS2017
- **Page officielle :** https://www.unb.ca/cic/datasets/ids-2017.html
- Les fichiers bruts sont conservés localement et ne sont pas versionnés dans ce dépôt.
- Le producteur publiera progressivement les enregistrements CSV dans Kafka afin de simuler un flux d'événements.

## Structure du projet

- `data/` : données locales (non versionnées)
- `ingestion/` : préparation des données et producteur
- `streaming/` : traitement Spark Structured Streaming
- `storage/` : stockage Lakehouse et couches Medallion
- `data_quality/` : contrôles de qualité
- `analytics/` : requêtes et indicateurs
- `ml/` : entraînement et scoring
- `orchestration/` : workflows Airflow
- `database/` : schéma PostgreSQL
- `dashboard/` : application Streamlit
- `monitoring/` : configuration de monitoring
- `tests/` : tests automatisés
- `docs/architecture.md` : architecture technique détaillée

## État du projet

L'analyse et la préparation initiale du dataset CIC-IDS2017, l'ingestion Kafka/NiFi ainsi que la validation Great Expectations sur les sorties locales précédentes (`storage/` et `storage/nifi/`) ont été exécutées localement. Le passage de `streaming/stream_processor.py` vers **Apache Iceberg + MinIO (S3A)** est en cours d'intégration et nécessite une validation de bout en bout avec MinIO démarré. Les composants Spark SQL, MLlib, PostgreSQL, MLflow et Streamlit restent à implémenter. Airflow et Grafana sont intégrés à Compose et ont été validés sur Docker local.

## Exécution

1. Copier le modèle de configuration :
   ```powershell
   Copy-Item .env.example .env
   ```
2. Remplacer les valeurs `change-me-*` et `change-this-*` dans `.env` par des secrets locaux.
3. Démarrer Kafka, NiFi et MinIO (le bucket MinIO est créé automatiquement par Spark au lancement) :
   ```powershell
   docker compose up -d kafka nifi minio
   ```
4. Vérifier les services :
   ```powershell
   docker compose ps
   docker compose logs -f kafka
   ```
5. Ouvrir NiFi sur <https://localhost:8443/nifi>, puis se connecter avec les identifiants définis dans `.env`.
6. Valider Kafka et publier les événements préparés :
   ```powershell
   docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list
   .\.venv\Scripts\python.exe ingestion\producer\producer.py
   ```

## Airflow et Grafana

Le DAG quotidien `soc_stream_pipeline` orchestre les étapes actuellement implémentées : contrôle des JSONL, publication des événements vers Kafka, traitement Spark en mode `--once` vers Iceberg, puis validations Great Expectations des couches Bronze, Silver, Gold et Quarantine. Les tâches s'exécutent dans cet ordre et une seule exécution du DAG peut être active à la fois. Le volume des données publiées suit `MAX_EVENTS` dans `.env` (100 par défaut). Le checkpoint dédié `checkpoints/airflow_network_events_iceberg` permet aux exécutions suivantes de ne lire que les nouveaux événements.

Le conteneur Airflow installe les dépendances du projet et Java 17 pour Spark. Il monte les scripts et les rapports de qualité du dépôt. Les briques ML, PostgreSQL et Streamlit n'ont pas encore de scripts ou services exécutables dans le projet et ne font donc pas partie de ce DAG.

Grafana utilise Prometheus et Kafka Exporter pour afficher l'état des brokers, les offsets des topics et le retard des groupes consommateurs.

Configurer `GRAFANA_ADMIN_PASSWORD` dans `.env`, puis démarrer les services :

```powershell
docker compose up -d --build kafka minio airflow kafka-exporter prometheus grafana
docker compose ps
docker compose logs airflow
```

Interfaces locales : Airflow http://localhost:8080, Grafana http://localhost:3000 et Prometheus http://localhost:9090. Les identifiants Airflow sont affichés au premier démarrage dans les logs. Le DAG démarre automatiquement chaque jour. Grafana utilise GRAFANA_ADMIN_USER et GRAFANA_ADMIN_PASSWORD.

Pour arrêter les conteneurs en conservant les volumes : `docker compose down`.

## Pipeline Spark

Après avoir démarré Kafka et MinIO, installer Java 17 si nécessaire :

```powershell
winget install --id EclipseAdoptium.Temurin.17.JDK --exact
```

Fermer puis rouvrir le terminal afin de charger `JAVA_HOME`. Sur Windows,
`JAVA_HOME` doit pointer vers le dossier du JDK 17 installé (par défaut sous
`C:\Program Files\Eclipse Adoptium\...-hotspot`).

Un seul processus Spark Structured Streaming doit traiter ces topics à la fois.
Vérifier qu'aucune application n'est déjà active avant de lancer une commande.
`stream_processor.py` écrit désormais dans les tables Apache Iceberg sur MinIO
(`soc_catalog.soc_stream.{bronze,silver,gold,quarantine}`). Sans argument,
Spark consomme `KAFKA_TOPIC` (par défaut `network-events`) avec le checkpoint
`checkpoints/spark_nifi_iceberg`.

Pour traiter le topic NiFi avec un checkpoint dédié :

```powershell
& .\.venv\Scripts\python.exe streaming\stream_processor.py --topic nifi-network-events --checkpoint checkpoints\spark_nifi_iceberg
```

Pour valider ensuite les tables Iceberg via Great Expectations :

```powershell
& .\.venv\Scripts\python.exe -m data_quality.validate_bronze --source iceberg
& .\.venv\Scripts\python.exe -m data_quality.validate_silver --source iceberg
& .\.venv\Scripts\python.exe -m data_quality.validate_gold --source iceberg
& .\.venv\Scripts\python.exe -m data_quality.validate_quarantine --source iceberg
```

Cette commande est une référence de configuration, pas une commande à lancer si
le processus Spark correspondant est déjà actif. Ne réutilisez pas un checkpoint
avec un autre topic ou d'autres chemins de sortie sans planifier un rejeu et
valider ses effets sur les données existantes.

Les valeurs de `.env` ne sont pas versionnées. Kafka reste accessible depuis l'hôte sur `localhost:9092`; les autres conteneurs utilisent `kafka:19092`.
