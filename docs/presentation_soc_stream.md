# Présentation SOC-STREAM — architecture et démonstration

**Durée visée : 14 min 45 s** (12 diapositives, rythme de soutenance).  
**Public :** jury de projet data/Big Data, connaissances techniques générales.  
**But :** présenter le besoin, l’architecture réellement implémentée, les résultats disponibles et les limites restantes sans présenter une validation partielle comme une réussite de bout en bout.

> **À actualiser avant l’oral :** les états des conteneurs, l’espace disque et les interfaces peuvent changer. Les constats de ce document reflètent les derniers contrôles effectués dans le dépôt et pendant cette session. Ne pas annoncer un DAG entièrement opérationnel : sa dernière exécution connue échoue sur les contrôles Silver. Ne pas annoncer le tableau Grafana comme consultable tant que son chargement n’a pas été réparé.

## Résumé du minutage

| Diapo | Sujet | Temps |
|---:|---|---:|
| 1 | Présentation du projet | 0:45 |
| 2 | Besoin et données | 1:05 |
| 3 | Architecture générale | 1:25 |
| 4 | Ingestion | 1:15 |
| 5 | Spark et couches Medallion | 1:30 |
| 6 | Qualité des données | 1:15 |
| 7 | Machine learning et MLflow | 1:25 |
| 8 | Orchestration Airflow | 1:30 |
| 9 | Supervision | 1:20 |
| 10 | Interfaces et scénario de démonstration | 1:05 |
| 11 | État réel, limites et risques | 1:25 |
| 12 | Conclusion et suite | 0:45 |
| **Total** |  | **14:45** |

---

## Diapositive 1 — SOC-STREAM : pipeline de détection d’intrusions

**Temps : 0:45**

### À afficher

- Plateforme Big Data de traitement d’événements réseau
- Classification binaire : **BENIGN** ou **ATTACK**
- Kafka, NiFi, Spark, MinIO/Iceberg, qualité des données et ML
- Une simulation de flux à partir du dataset historique CIC-IDS2017

### Visuel suggéré

Un flux simple « événements réseau → traitement → indicateurs / modèle », avec le nom SOC-STREAM et les deux classes BENIGN / ATTACK.

### Notes orales

« SOC-STREAM est un prototype de plateforme data appliqué à la détection d’intrusions réseau. L’objectif est de faire circuler des événements à travers une chaîne d’ingestion et de traitement, de conserver les données à plusieurs niveaux de qualité, puis d’explorer une classification BENIGN ou ATTACK. Le projet assemble des outils Big Data et de machine learning. Il faut préciser dès le départ que le flux provient du dataset historique CIC-IDS2017 : il simule une ingestion continue, ce n’est pas une capture réseau de production en direct. »

---

## Diapositive 2 — Besoin et données utilisées

**Temps : 1:05**

### À afficher

- CIC-IDS2017 fournit des flux réseau étiquetés
- Préparation des données en JSONL, puis publication progressive
- Les données portent des caractéristiques numériques et un label
- La cible ML regroupe les labels : `BENIGN → 0`, autres labels → `1`
- Le dataset brut et les données préparées restent locaux, hors Git

### Visuel suggéré

Exemple schématique d’un événement : `event_id`, `source_file`, caractéristiques réseau, `Label`, horodatage d’ingestion.

### Notes orales

« Le cas d’usage part de CIC-IDS2017, un jeu de données annoté qui contient des caractéristiques décrivant des flux réseau. Les scripts du projet préparent les enregistrements pour les publier comme des messages JSON. Le label d’origine est conservé ; le pipeline dérive également une cible binaire pour le modèle. Cette approche permet d’expérimenter et de rejouer un flux, mais elle ne démontre pas encore la détection d’attaques inconnues sur du trafic réel. Le découpage d’évaluation et le caractère historique des données doivent rester visibles quand on interprète les scores. »

---

## Diapositive 3 — Architecture : du fichier aux résultats

**Temps : 1:25**

### À afficher

- Deux chemins d’ingestion distincts : producteur Python et NiFi
- Kafka transporte les événements sur des topics dédiés
- Spark consomme un topic et écrit les couches Iceberg sur MinIO
- Airflow orchestre le chemin du producteur Python actuellement configuré
- ML et supervision sont des branches transversales, avec des niveaux d’intégration différents

### Diagramme

```mermaid
flowchart LR
  subgraph Source[Source et ingestion]
    CSV[CIC-IDS2017 CSV] --> PREP[Préparation JSONL]
    PREP --> PY[Producteur Python]
    PREP --> NIFI[NiFi]
  end
  subgraph Transport[Transport Docker]
    PY -->|network-events| KAFKA[Kafka]
    NIFI -->|nifi-network-events| KAFKA
  end
  subgraph Traitement[Traitement et stockage]
    KAFKA --> SPARK[Spark Structured Streaming<br/>mode borné --once dans le DAG]
    SPARK --> BRONZE[Bronze]
    BRONZE --> SILVER[Silver]
    SILVER --> GOLD[Gold]
    SPARK --> QUAR[Quarantine]
    BRONZE -. tables Iceberg .-> MINIO[MinIO / Iceberg]
    SILVER -. tables Iceberg .-> MINIO
    GOLD -. tables Iceberg .-> MINIO
    QUAR -. table Iceberg .-> MINIO
  end
  AIRFLOW[Airflow] -. vérifie, publie, lance Spark,<br/>valide les couches .-> PY
  AIRFLOW -.-> SPARK
  AIRFLOW -.-> GE[Great Expectations]
  JSONL[JSONL préparés] --> MLFLOW[Entraînement MLlib<br/>et suivi MLflow local]
  MLFLOW --> MODEL[Modèle et prédictions]
  KAFKA -. métriques Kafka Exporter .-> PROM[Prometheus]
  PROM --> GRAFANA[Grafana]
  PROM -. sondes de disponibilité .-> SERVICES[Airflow, MinIO,<br/>NiFi, Grafana]
```

> **Lecture du schéma :** les lignes pleines représentent les flux de données configurés ; les lignes pointillées représentent orchestration, stockage physique ou supervision. Le DAG `soc_stream_pipeline` utilise `network-events`. NiFi publie séparément sur `nifi-network-events` : ce chemin n’est pas orchestré par ce DAG.

### Notes orales

« Voici la vue d’ensemble en distinguant le chemin réellement utilisé par Airflow et le chemin NiFi. Le producteur Python publie sur `network-events`. NiFi a son propre topic, `nifi-network-events`. Spark accepte un topic sélectionné et écrit quatre couches Iceberg dans MinIO. Le DAG est configuré sur le topic du producteur Python ; il ne pilote donc pas automatiquement l’ensemble des deux chemins. Le ML s’exécute à part à partir des JSONL locaux et MLflow enregistre les expériences dans une base locale. Prometheus collecte des métriques Kafka et sonde la disponibilité de quelques services. »

---

## Diapositive 4 — Ingestion : Python et NiFi

**Temps : 1:15**

### À afficher

- Préparation JSONL depuis CIC-IDS2017
- Producteur Python : topic `network-events`
- NiFi : enrichit avec `source_file` et `ingestion_timestamp`, topic `nifi-network-events`
- Kafka est le tampon et le journal des messages consommés par Spark
- Le nombre d’événements du producteur Airflow est borné par `MAX_EVENTS` (100 par défaut)

### Visuel suggéré

Deux voies parallèles convergeant vers Kafka, avec le nom de chaque topic affiché. Ajouter une icône « replay » près de Kafka.

### Notes orales

« L’ingestion existe sous deux formes. Le producteur Python lit les JSONL préparés, enrichit les messages et les envoie au topic `network-events`. NiFi lit les mêmes fichiers et les publie sur un topic distinct, avec le nom du fichier source et un horodatage. Kafka conserve les messages et fournit les offsets utilisés au traitement. Les historiques NiFi du dépôt décrivent une validation de flow avec des processors actifs, mais des republications antérieures ont laissé des messages répétés dans Kafka. Il ne faut donc pas interpréter un offset comme un nombre d’événements métier uniques. »

---

## Diapositive 5 — Spark et les couches Bronze, Silver, Gold

**Temps : 1:30**

### À afficher

- Spark Structured Streaming lit Kafka
- `--once` borne le traitement aux données disponibles pour l’exécution
- **Bronze :** messages reçus et métadonnées Kafka
- **Silver :** événements parsés, typés, normalisés et dédupliqués
- **Gold :** agrégats par fenêtre et label
- Les tables Iceberg et leurs fichiers sont stockés dans MinIO

### Visuel suggéré

Trois blocs en escalier Bronze → Silver → Gold, avec Quarantine en sortie latérale pour les événements invalides.

### Notes orales

« Spark parse les messages, vérifie les champs requis et répartit les enregistrements conformes et rejetés. Bronze conserve l’événement brut et sa provenance technique. Silver produit les événements typés et normalisés, avec une cible binaire et une déduplication de flux. Les événements qui échouent aux règles partent en Quarantine. Gold calcule des agrégats temporels par label, notamment les volumes et nombres d’attaques. Les tables sont Iceberg et les données résident sur MinIO. Le mode `--once` borne une exécution pour une démo ou un DAG ; il ne constitue pas un service de streaming permanent. »

---

## Diapositive 6 — Great Expectations : contrôler et rendre visible

**Temps : 1:15**

### À afficher

- Contrôles de schéma, valeurs nulles, types, unicité et cohérence métier
- Validations séparées pour Bronze, Silver, Gold et Quarantine
- Rapports CSV enregistrés dans `data_quality/reports/`
- Le contexte Great Expectations utilisé est éphémère
- **Data Docs n’est pas configuré** ; il n’y a pas d’interface Web GX dans l’état actuel

### Visuel suggéré

Un extrait synthétique d’un rapport CSV avec colonnes `check`, `success`, `unexpected_count` ; surligner un contrôle en échec.

### Notes orales

« Great Expectations contrôle plusieurs propriétés des couches : structure attendue, nullité, types, unicité des événements ou cohérence des agrégats. Les scripts produisent des rapports CSV dans le dépôt, réutilisables pour expliquer le résultat. Le contexte est créé de façon éphémère ; aucune configuration Data Docs n’a été trouvée. Cela signifie que Great Expectations n’a pas actuellement son propre portail Web dans ce projet. Les résultats sont consultables dans les CSV et dans les journaux des tâches Airflow. Un échec est une information de qualité à traiter, pas un résultat à masquer pour faire apparaître le pipeline comme vert. »

---

## Diapositive 7 — Machine learning et suivi MLflow

**Temps : 1:25**

### À afficher

- Pipeline Random Forest basé sur Spark MLlib
- Trois configurations suivies : `rf_baseline`, `rf_tuned`, `rf_weighted`
- Résultats consignés dans MLflow : paramètres, métriques, figures et modèles
- Valeurs documentées : F1 attaque 0,9825 à 0,9924 ; ROC-AUC 0,9993 à 0,9996
- Modèle pondéré sauvegardé ; scoring de six lignes documenté
- Scores sur le dataset local seulement, pas sur une validation externe

### Visuel suggéré

Tableau comparatif des trois runs, avec F1 et ROC-AUC. Ajouter une note « split local CIC-IDS2017 ».

| Run | Accuracy | F1 attaque | ROC-AUC |
|---|---:|---:|---:|
| `rf_baseline` | 0,9868 | 0,9825 | 0,9993 |
| `rf_tuned` | 0,9940 | 0,9921 | 0,9995 |
| `rf_weighted` | 0,9942 | 0,9924 | 0,9996 |

### Notes orales

« La partie ML compare trois variantes Random Forest sur les caractéristiques numériques du dataset. La documentation du module rapporte un split de 20 714 lignes d’entraînement et 5 012 de test, ainsi que les métriques montrées ici. Le run pondéré est celui qui présente le meilleur F1 attaque parmi les trois. Les paramètres, métriques et artefacts sont suivis dans MLflow, et un modèle final a été chargé pour scorer un petit fichier de six lignes. Ces résultats décrivent un split local ; ils ne prouvent pas la performance sur un autre réseau. La base MLflow est locale, et son interface doit être démarrée séparément. »

---

## Diapositive 8 — Airflow : l’orchestrateur et l’état réel du DAG

**Temps : 1:30**

### À afficher

```text
validate_jsonl_inputs
  → publish_events_to_kafka
  → process_kafka_to_iceberg
  → validate_bronze
  → validate_silver
  → validate_gold
  → validate_quarantine
```

- DAG : `soc_stream_pipeline`, planification quotidienne, une exécution à la fois
- Interface Airflow disponible sur le port 8080 quand le conteneur est démarré
- Dernier run contrôlé : Bronze passe, Silver échoue
- Silver : 26 720 lignes sans `source_file`, 200 `event_id` signalés non uniques
- Le DAG **n’est pas encore validé de bout en bout**

### Visuel suggéré

Graphe de tâches Airflow avec les premières étapes vertes et `validate_silver` rouge ; préciser « dernier run connu ».

### Notes orales

« Airflow contient un DAG qui vérifie les fichiers, publie les événements, exécute Spark en mode borné, puis valide les quatre couches. L’interface et le DAG sont disponibles, mais la présence du DAG ne veut pas dire que toute la chaîne réussit. Lors du dernier run consulté, la validation Bronze a passé et Silver a échoué sur deux contrôles : 26 720 valeurs `source_file` nulles et 200 doublons d’`event_id`. Il faut réparer la provenance des anciennes lignes et clarifier la déduplication/idempotence avant de relancer une validation complète. C’est pourquoi je décris le DAG comme intégré, mais non opérationnel de bout en bout. »

---

## Diapositive 9 — Prometheus et Grafana : portée actuelle

**Temps : 1:20**

### À afficher

- Kafka Exporter : brokers, offsets et métriques de groupes consommateurs
- Blackbox Exporter : sondes HTTP pour Airflow, MinIO, Grafana, Prometheus
- Sonde TCP du port NiFi
- Alertes définies : cible indisponible, service indisponible, aucun broker
- Les sondes mesurent la disponibilité, pas le CPU, la mémoire ou les files internes NiFi
- Dernier contrôle : endpoints Prometheus et sondes joignables ; le dashboard Grafana n’était pas chargé

### Visuel suggéré

Panneau synthétique UP/DOWN plus flèches vers Prometheus. Distinguer « métriques Kafka » et « sondes de service ».

### Notes orales

« Prometheus collecte les métriques exposées par Kafka Exporter, dont le nombre de brokers et les offsets. Blackbox Exporter teste des endpoints de santé HTTP pour Airflow, MinIO, Grafana et Prometheus, et le port TCP de NiFi. Des règles d’alerte signalent une cible en panne ou l’absence de broker. La portée est volontairement modeste : une sonde qui réussit indique que le service répond, pas que le traitement métier est correct. Lors du dernier diagnostic, Prometheus répondait et ses cibles étaient UP, tandis que le nouveau dashboard Grafana renvoyait “Dashboard not found” car il n’avait pas été rechargé. »

---

## Diapositive 10 — Interfaces et scénario de démonstration

**Temps : 1:05**

### À afficher

| Interface | Adresse locale | Ce qu’on y montre |
|---|---|---|
| NiFi | `https://localhost:8443/nifi` | Flow d’ingestion et processors |
| MinIO Console | `http://localhost:9001` | Buckets et objets, si présents |
| Airflow | `http://localhost:8080` | DAG et état des tâches |
| Prometheus | `http://localhost:9090/targets` | Cibles et disponibilité |
| Grafana | `http://localhost:3000` | Tableau seulement après réparation du provisioning |
| MLflow | `http://localhost:5000` | Runs, paramètres et métriques, après démarrage local |

- Ne pas afficher les mots de passe dans l’enregistrement vidéo
- Préparer les onglets avant l’enregistrement ; montrer les états et les rapports, pas les secrets

### Notes orales

« Pour la démonstration, je commence par NiFi et le topic Kafka pour expliquer l’ingestion, puis je montre MinIO pour situer les données. Dans Airflow, je présente le graphe et le statut réellement observé, en précisant l’échec Silver. Prometheus permet de montrer les cibles de supervision. Le tableau Grafana ne doit être présenté comme disponible qu’après correction de son chargement. MLflow s’ouvre sur le port 5000 quand son serveur local est lancé ; la base contient les runs, mais le serveur n’est pas permanent. Avant de filmer, il faut vérifier chaque lien et masquer les identifiants. »

---

## Diapositive 11 — État, limites et points de vigilance

**Temps : 1:25**

### À afficher

| Élément | État à présenter |
|---|---|
| Kafka, MinIO, NiFi | Intégrés à Compose ; sondes récemment UP. Les validations NiFi décrites dans les docs sont historiques. |
| Spark → Iceberg | Traitement borné présent ; Bronze a passé au dernier DAG, Silver bloque la chaîne. |
| Great Expectations | Contrôles exécutables et rapports CSV ; pas de Data Docs UI configurée. |
| Airflow | Interface et DAG présents ; dernière exécution connue en échec Silver. |
| MLlib / MLflow | Trois runs et modèle local documentés ; UI MLflow à démarrer séparément. |
| Prometheus / Grafana | Prometheus joignable et sondes UP au dernier contrôle ; dashboard Grafana non chargé. |
| PostgreSQL / Streamlit | Pas de service ou application exécutable identifié dans le Compose actuel. |

- Le Compose Airflow installe actuellement PySpark 4.1.4 et Java 17 ; Spark s’exécute dans le conteneur Airflow pour le DAG
- L’architecture souhaitée « Spark local Windows, Airflow sans PySpark » reste une évolution, pas l’implémentation actuelle
- Le dernier contrôle a indiqué 0 Go libres sur C: ; les réparations de données et nouveaux démarrages sont à faire après libération d’espace

### Notes orales

« Cette diapositive sépare ce qui existe de ce qui reste à faire. Les composants principaux sont décrits dans Compose, mais la validation du pipeline est incomplète. Airflow embarque actuellement Java et PySpark dans son image et lance Spark depuis sa tâche ; l’option Spark local sous Windows sans PySpark dans Airflow n’est pas celle configurée aujourd’hui. PostgreSQL et Streamlit apparaissent dans l’architecture cible, mais je n’ai pas trouvé leurs services exécutables dans le Compose actuel. Enfin, l’espace disque local a été mesuré nul au dernier contrôle : toute réécriture Iceberg ou opération Docker doit attendre une libération d’espace. »

---

## Diapositive 12 — Conclusion et prochaines étapes

**Temps : 0:45**

### À afficher

1. Libérer de l’espace disque
2. Corriger les lignes Silver historiques et rendre les écritures idempotentes
3. Exécuter réellement le DAG complet et conserver les preuves
4. Recharger puis vérifier le dashboard Grafana
5. Démarrer MLflow pour montrer les runs existants

### Notes orales

« SOC-STREAM réunit déjà les briques d’une chaîne Big Data de sécurité et une expérimentation ML documentée. La prochaine étape est de fiabiliser la donnée Silver, puis de réussir une exécution Airflow complète. Ensuite, le dashboard Grafana doit être rechargé et vérifié, et MLflow peut être démarré pour présenter les expériences déjà enregistrées. La réussite sera démontrée par des états visibles et des rapports, et non déduite de la simple présence des services dans le fichier Compose. »

---

## Fichiers du projet à citer pendant les questions

- [Architecture détaillée](architecture.md)
- [README du projet](../README.md)
- [DAG Airflow](../orchestration/dags/soc_stream_pipeline.py)
- [Traitement Spark](../streaming/stream_processor.py)
- [Validation Silver](../data_quality/validate_silver.py)
- [Rapport Silver courant](../data_quality/reports/silver_validation_report.csv)
- [Module ML et suivi MLflow](../ml/README.md)
- [Configuration Prometheus](../monitoring/prometheus.yml)
- [Règles d’alerte](../monitoring/alerts.yml)
- [Provisioning Grafana](../monitoring/grafana/provisioning/dashboards/dashboards.yml)

## Conseils pour adapter aux questions du jury

- **« Est-ce du trafic live ? »** Non : le flux est simulé depuis CIC-IDS2017.
- **« Airflow orchestre-t-il NiFi ? »** Pas dans le DAG actuel : le DAG publie via le producteur Python sur `network-events`; NiFi publie sur un topic séparé.
- **« Le DAG fonctionne-t-il ? »** Il est présent et exécutable, mais la dernière exécution connue échoue à la validation Silver. Il ne faut pas le qualifier d’opérationnel avant un run complet réussi.
- **« Great Expectations a-t-il une interface ? »** Les Data Docs ne sont pas configurées ; les rapports sont des CSV.
- **« Que surveille Grafana/Prometheus ? »** Les métriques Kafka et la disponibilité de services, pas les métriques détaillées de NiFi ou la qualité métier des événements.
- **« Les scores ML sont-ils généralisables ? »** Ils proviennent d’un split local CIC-IDS2017 ; une évaluation externe reste à faire.
- **« Spark est-il local sur Windows ? »** Dans le DAG actuel, Spark est exécuté dans l’image Airflow, qui installe PySpark et Java. L’architecture alternative reste à implémenter.
