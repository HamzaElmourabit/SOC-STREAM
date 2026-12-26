# SOC-STREAM

## Big Data Network Intrusion Detection Platform

SOC-STREAM est un prototype Big Data de détection d’intrusions réseau. Il
simule l’arrivée d’événements à partir du dataset historique CIC-IDS2017,
construit un lakehouse Bronze/Silver/Gold et présente des indicateurs de
trafic et de qualité. Le dépôt rassemble l’ingestion NiFi/Kafka, le traitement
Spark, l’orchestration Airflow, le dashboard Streamlit, la supervision
Prometheus/Grafana ainsi qu’un module ML Spark MLlib suivi dans MLflow.

> Le flux d’entrée utilise des données CIC-IDS2017 préparées. Il s’agit d’une
> simulation reproductible, pas d’une sonde connectée à un réseau de
> production. Le traitement Spark du DAG est borné (`--once`).

## Architecture

```mermaid
flowchart LR
    DATA["CIC-IDS2017<br/>JSONL préparés"] --> NIFI["Apache NiFi"]
    NIFI -->|"nifi-network-events"| KAFKA["Apache Kafka"]
    KAFKA --> SPARK["Spark Structured Streaming<br/>mode borné"]
    SPARK --> BRONZE["Bronze<br/>Iceberg / MinIO"]
    BRONZE --> SILVER["Silver<br/>typé, nettoyé, dédupliqué"]
    SILVER --> GOLD["Gold<br/>agrégats métier"]
    GOLD --> UI["Streamlit"]
    AIRFLOW["Airflow DAG"] -. "vérifie et orchestre" .-> NIFI
    AIRFLOW -. "déclenche" .-> SPARK
    AIRFLOW -. "valide" .-> GX["Great Expectations"]
    PROM["Prometheus"] --> GRAF["Grafana"]
    KAFKA --> PROM
    DATA --> ML["Spark MLlib<br/>Random Forest offline"]
    ML --> MLF["MLflow"]
```

L’architecture détaillée et les choix de conception sont décrits dans
[`docs/architecture.md`](docs/architecture.md). Le DAG
[`soc_stream_pipeline`](orchestration/dags/soc_stream_pipeline.py) contrôle
les entrées, vérifie que NiFi publie des événements, lance Spark sur le topic
`nifi-network-events`, valide les couches de données et publie l’instantané
consommé par Streamlit.

## Aperçu visuel

### Architecture globale

![Architecture SOC-STREAM — composants et flux](docs/rapport_assets/architecture_soc_stream.png)

### Architecture Docker détaillée

![Architecture SOC-STREAM avec les services Docker](docs/rapport_assets/architecture_soc_stream_docker_white.png)

### Pipeline de données Medallion

![Pipeline NiFi, Kafka, Spark et couches Medallion](docs/rapport_assets/pipeline_medallion.png)

### Résultats du modèle de machine learning

![Métriques Spark MLlib sur le jeu de test CIC-IDS2017](docs/rapport_assets/ml_metrics.png)

## Composants

| Composant | Responsabilité |
| --- | --- |
| Apache NiFi | Lit les JSONL préparés et publie les événements vers Kafka. |
| Apache Kafka | Transporte les messages; le DAG utilise `nifi-network-events`. |
| Apache Spark | Lit Kafka, normalise les événements et produit les couches Medallion en mode borné. |
| Apache Iceberg / MinIO | Stockage lakehouse et gestion des tables/snapshots. |
| Great Expectations | Valide le schéma, les valeurs, les clés et les rapports des couches. |
| Apache Airflow | Ordonne les contrôles NiFi/Kafka, Spark, Great Expectations et la publication dashboard. |
| Streamlit | Présente la vue métier et les rapports de qualité. |
| Prometheus / Grafana | Collecte et affiche les indicateurs techniques et Kafka. |
| Spark MLlib / MLflow | Entraîne et compare des Random Forest hors ligne; conserve paramètres, métriques et artefacts. |

### Couches Medallion

- **Bronze** conserve les événements reçus et leurs informations de provenance
  Kafka (topic, partition, offset) et d’ingestion.
- **Silver** normalise les types, conserve `source_file`, contrôle les valeurs
  et déduplique les enregistrements selon les coordonnées Kafka.
- **Gold** regroupe les événements par fenêtre et catégorie pour fournir des
  indicateurs métier au dashboard.
- **Quarantine** conserve les événements rejetés avec leur motif afin de rendre
  les anomalies inspectables.

## Structure du dépôt

```text
dashboard/                 Application Streamlit et export des agrégats Gold
data_quality/              Validations Great Expectations et réparations
ingestion/nifi/            Image et provisionnement du flow NiFi
ingestion/producer/        Préparation et producteur Kafka Python
ml/                        Entraînement, évaluation et scoring MLlib/MLflow
monitoring/                Configuration Prometheus, alertes et dashboards Grafana
orchestration/dags/        DAG Airflow SOC-STREAM
streaming/                 Traitement Spark Structured Streaming et Iceberg
tests/                     Tests automatisés
docs/                      Architecture, présentation, discours et rapport final
docker-compose.yml         Services locaux et volumes persistants
```

## Prérequis

- Windows 10/11 avec Docker Desktop et Docker Compose v2 pour la démonstration
  locale.
- Git et Python 3.11 ou 3.12 pour les outils et tests locaux.
- Java 17 pour Spark. Sous Windows, Spark local nécessite aussi une
  installation Hadoop/`winutils.exe` compatible.
- Espace disque suffisant pour les images Docker, les journaux Kafka/NiFi et
  les snapshots Iceberg. Les données de test locales ne sont pas versionnées.

## Configuration et démarrage local

Depuis PowerShell, à la racine du dépôt :

```powershell
Copy-Item .env.example .env
```

Remplacez dans `.env` les valeurs `change-me-*` et `change-this-*` par des
secrets locaux. Le fichier `.env` est ignoré par Git. Ne publiez pas de
credentials, jetons NiFi ou secrets MinIO/Grafana.

Vérifiez la configuration Compose puis démarrez la plateforme :

```powershell
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

Attendez les healthchecks de Kafka et du dashboard avant de lancer une
exécution Airflow. Pour diagnostiquer un service :

```powershell
docker compose logs --tail 100 kafka
docker compose logs --tail 100 nifi
docker compose logs --tail 100 airflow
docker compose logs --tail 100 streamlit-dashboard
```

Le DAG `soc_stream_pipeline` est planifié quotidiennement et peut aussi être
lancé manuellement depuis Airflow. Suivez l’état des tâches; un scheduler sain
ne remplace pas la vérification d’un run terminé avec succès.

### Interfaces locales

| Interface | Adresse | Détail |
| --- | --- | --- |
| NiFi | <https://localhost:8443/nifi> | Identifiants définis dans `.env`. |
| Airflow | <http://localhost:8080> | Au premier démarrage, récupérer l’utilisateur/mot de passe dans les logs Airflow. |
| Streamlit | <http://localhost:8501> | Vue métier et page qualité Great Expectations. |
| MinIO Console | <http://localhost:9001> | Identifiants MinIO du fichier `.env`. |
| Prometheus | <http://localhost:9090> | Targets et requêtes PromQL. |
| Grafana | <http://localhost:3000> | Identifiants `GRAFANA_ADMIN_USER` et `GRAFANA_ADMIN_PASSWORD`. |
| Kafka | `localhost:9092` | Broker; aucune interface web Kafka n’est fournie. |

Great Expectations n’a pas de serveur web séparé dans Compose : ses rapports
sont consultés via Streamlit et les fichiers `data_quality/reports/`.
MLflow est un outil du chemin ML hors ligne; son interface locale peut être
lancée selon les instructions de [`ml/README.md`](ml/README.md).

### Démonstration du pipeline

1. Confirmer que Kafka, NiFi et MinIO sont prêts avec `docker compose ps`.
2. Dans NiFi, vérifier le flow SOC-STREAM et ses processeurs.
3. Dans Kafka, vérifier le topic `nifi-network-events` et les événements.
4. Dans Airflow, déclencher `soc_stream_pipeline` et suivre chaque tâche.
5. Vérifier les tables Bronze, Silver, Gold et Quarantine dans MinIO/Iceberg.
6. Consulter les rapports de validation et la vue métier Streamlit.
7. Consulter les métriques Prometheus et les dashboards Grafana.

Pour arrêter les services en conservant les données et volumes :

```powershell
docker compose down
```

N’utilisez pas `docker compose down -v` si vous devez conserver les volumes.

## Mode Spark borné

Le DAG lance Spark avec `--once` sur `nifi-network-events` et un checkpoint
dédié sous `checkpoints/airflow_nifi_network_events_iceberg`. Le mode borné
traite les messages disponibles puis termine l’exécution; il ne maintient pas
une application Spark permanente. Ne démarrez pas deux consommateurs Spark
avec le même checkpoint. Ne réutilisez pas un checkpoint pour un autre topic
ou une configuration de sortie différente.

Pour démarrer Spark depuis l’hôte, après avoir préparé Kafka, MinIO, Java 17 et
`.env` :

```powershell
& .\.venv\Scripts\python.exe -m streaming.stream_processor `
  --once `
  --topic nifi-network-events `
  --checkpoint checkpoints\spark_nifi_iceberg
```

## Qualité des données

Les contrôles peuvent être lancés depuis l’environnement Python lorsque les
tables Iceberg sont accessibles :

```powershell
python -m data_quality.validate_bronze --source iceberg
python -m data_quality.validate_silver --source iceberg
python -m data_quality.validate_gold --source iceberg
python -m data_quality.validate_quarantine --source iceberg
```

Chaque commande produit un rapport CSV sous `data_quality/reports/`. Les
résultats doivent être interprétés avec leur date et l’état de la table
validée. Les scripts de réparation Bronze/Silver sont des opérations séparées
et doivent être utilisés avec un checkpoint et un état des données adaptés.

## Machine learning

Le module ML utilise Spark MLlib pour comparer trois classifieurs Random
Forest (`rf_baseline`, `rf_tuned`, `rf_weighted`). La préparation impute les
valeurs manquantes, assemble 77 caractéristiques numériques et sépare les
jeux d’entraînement et de test. MLflow journalise les paramètres, métriques et
artefacts. Le scoring actuel est hors ligne sur CIC-IDS2017 : il ne s’agit pas
d’une détection d’attaque en direct reliée au topic Kafka.

Instructions détaillées : [`ml/README.md`](ml/README.md).

## Tests et intégration continue

Installer les dépendances puis exécuter la suite localement :

```powershell
python -m pip install -r requirements.txt
python -m pytest -q
```

Les tests couvrent les règles de normalisation, le traitement Spark, les
couches de qualité, les réparations Silver, le provisionnement NiFi et les
écritures Gold. Les tests Spark nécessitent Java 17. La CI GitHub Actions
installe Java et Python puis exécute `pytest`; le statut est visible dans
l’onglet **Actions** du dépôt.

## Documentation et livrables

- [Architecture technique](docs/architecture.md)
- [Rapport final](docs/Rapport_Final_SOC_STREAM_v2.docx)
- [Présentation](docs/Presentation_SOC_STREAM_blanc.pptx)
- [Discours de présentation](docs/Discours_Presentation_SOC_STREAM.md)
- [MLlib et MLflow](ml/README.md)

## Données et sécurité

Le dataset source CIC-IDS2017 doit être obtenu depuis la
[page officielle CIC-IDS2017](https://www.unb.ca/cic/datasets/ids-2017.html).
Les fichiers bruts et préparés, checkpoints, volumes Docker, modèles, sorties
MLflow et `.env` ne sont pas destinés au dépôt. Les ports de Compose sont liés
à loopback pour la démonstration locale; cette configuration n’est pas une
configuration de production.
