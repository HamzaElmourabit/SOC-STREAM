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

L'analyse et la préparation initiale du dataset CIC-IDS2017 ainsi que les premiers contrôles sur les échantillons JSONL ont été réalisés localement. Les composants Kafka, Spark, MinIO/Iceberg, ML, base de données et interfaces doivent être considérés comme **à implémenter ou à valider** tant que leurs tests d'intégration n'ont pas été exécutés.

## Exécution

1. Copier le modèle de configuration :
   ```powershell
   Copy-Item .env.example .env
   ```
2. Remplacer les valeurs `change-me-*` dans `.env` par des secrets locaux.
3. Démarrer Kafka et NiFi :
   ```powershell
   docker compose up -d kafka nifi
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

## Pipeline Spark

Après avoir démarré Kafka, installer Java 17 si nécessaire :

```powershell
winget install --id EclipseAdoptium.Temurin.17.JDK --exact
```

Fermer puis rouvrir le terminal afin de charger `JAVA_HOME`. Sur Windows,
`JAVA_HOME` doit pointer vers le dossier du JDK 17 installé (par défaut sous
`C:\Program Files\Eclipse Adoptium\...-hotspot`).

Un seul processus Spark Structured Streaming doit traiter ces topics à la fois.
Vérifier qu'aucune application n'est déjà active avant de lancer une commande.
Sans argument, Spark consomme `KAFKA_TOPIC` (par défaut `network-events`) et
utilise `storage/bronze`, `storage/silver`, `storage/gold`,
`storage/quarantine` et `checkpoints/spark`.

Pour traiter le topic NiFi, la commande Spark de référence consomme
`nifi-network-events` avec des chemins et un checkpoint distincts :

```powershell
& .\.venv\Scripts\python.exe streaming\stream_processor.py --topic nifi-network-events --checkpoint checkpoints\spark_nifi --bronze storage\nifi\bronze --silver storage\nifi\silver --gold storage\nifi\gold --quarantine storage\nifi\quarantine
```

Cette commande est une référence de configuration, pas une commande à lancer si
le processus Spark correspondant est déjà actif. Ne réutilisez pas un checkpoint
avec un autre topic ou d'autres chemins de sortie sans planifier un rejeu et
valider ses effets sur les données existantes.

Les valeurs de `.env` ne sont pas versionnées. Kafka reste accessible depuis l'hôte sur `localhost:9092`; les autres conteneurs utilisent `kafka:19092`.
