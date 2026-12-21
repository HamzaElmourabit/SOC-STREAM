# Discours de soutenance — SOC-STREAM

**Durée visée : environ 14 minutes**, selon le débit et les transitions. Le texte suit les 15 diapositives de `Presentation_SOC_STREAM_blanc.pptx`.

> Avant la soutenance, actualiser le statut du run Airflow dans les diapositives 10, 13 et 14. Le dernier relevé utilisé pour ce discours indiquait que le run lancé après réparation de Bronze était encore en cours.

## Diapositive 1 — SOC-STREAM

Bonjour à toutes et à tous. Nous vous présentons SOC-STREAM, un prototype Big Data pour analyser des données réseau et étudier la détection d’intrusions.

Le projet relie l’ingestion NiFi, Kafka, le traitement Spark, le stockage MinIO et Iceberg, les contrôles qualité et la visualisation. Nous parlerons aussi du Machine Learning.

Nous allons distinguer ce qui est implémenté de ce qui a été réellement exécuté et vérifié. Les noms de l’équipe et de l’encadrant sont à compléter sur cette première diapositive.

## Diapositive 2 — Pourquoi analyser les événements réseau ?

Les événements réseau peuvent être nombreux et difficiles à exploiter. Il faut les collecter, garder leur provenance, les nettoyer et produire des indicateurs compréhensibles.

Notre cas d’usage repose sur CIC-IDS2017, avec des exemples de trafic bénin et de plusieurs catégories d’attaques. Ce dataset permet de tester le traitement distribué.

Notre prototype rejoue des données préparées ; il ne capte pas le trafic d’un réseau d’entreprise et n’est pas une sonde de production. La question étudiée est comment transformer ces événements en données de qualité et indicateurs d’analyse.

## Diapositive 3 — Ce que demande le cahier des charges

Le cahier demande une plateforme décisionnelle de bout en bout : une source en flux ou CDC, un Lakehouse comme Iceberg et des contrôles Great Expectations.

Il demande aussi une couche analytique, un modèle Spark MLlib avec feature engineering, Airflow et MLflow, un dashboard métier et une supervision Grafana.

La gouvernance, la sécurité et le RGPD sont également demandés, ainsi qu’un support de 10 à 15 diapositives et une démonstration. Nous préciserons les preuves et le niveau d’avancement de chaque volet.

## Diapositive 4 — Architecture retenue : orientation Kappa

Le projet s’oriente vers Kappa : Kafka conserve un journal d’événements qui alimente le traitement et peut servir au rejeu. Le schéma montre le chemin des fichiers préparés aux tables Iceberg, puis aux interfaces.

Le traitement Spark du DAG reste borné : AvailableNow traite les messages disponibles puis s’arrête, avec un checkpoint pour reprendre aux bons offsets. Ce n’est pas une analyse continue en production.

L’apprentissage Machine Learning est hors ligne. Nous parlons donc d’une orientation Kappa, sans prétendre que toutes les propriétés d’une plateforme temps réel sont démontrées.

## Diapositive 5 — Ingestion : NiFi alimente Kafka

La source est constituée de fichiers JSONL préparés depuis CIC-IDS2017. NiFi ingère les événements et les publie dans le topic Kafka `nifi-network-events`.

Airflow vérifie les fichiers, les processeurs NiFi et la présence de messages dans le topic. Cette tâche a réussi dans des runs précédents, ce qui prouve le chemin de démonstration.

Cela ne prouve pas la collecte d’un réseau réel ni un débit soutenu. En démonstration, nous montrons le flux NiFi, puis le topic et ses messages dans Kafka.

## Diapositive 6 — Spark construit les couches du Lakehouse

Spark Structured Streaming lit le topic Kafka et analyse le contenu des événements. Le traitement conserve également les coordonnées Kafka — topic, partition et offset — qui permettent de tracer chaque message et de contrôler les doublons.

Les données sont organisées en couches. Bronze conserve les événements reçus avec leur provenance. Silver contient les événements nettoyés, typés et enrichis. Gold rassemble des agrégats par fenêtre temporelle et par catégorie. Les enregistrements rejetés sont orientés vers Quarantine avec leur raison de rejet.

Les tables Iceberg sont stockées dans MinIO. Dans le DAG, Spark utilise l’option `--once` et le déclencheur AvailableNow : il traite les messages disponibles, puis termine. Les checkpoints encadrent la reprise. Il s’agit d’un traitement borné adapté à la démonstration, pas d’un flux permanent toujours actif.

## Diapositive 7 — Qualité : anomalie Bronze identifiée puis corrigée

Les contrôles Great Expectations ont révélé un problème d’unicité dans Bronze. Plusieurs checkpoints avaient relu les mêmes offsets Kafka alors que l’écriture Bronze ajoutait les lignes en mode append. Le validateur a donc retrouvé plusieurs lignes associées aux mêmes coordonnées Kafka.

Le diagnostic a compté 54 044 lignes au total pour 27 222 coordonnées Kafka uniques. Cela correspond à 26 822 répétitions supplémentaires. Aucun conflit de contenu n’a été détecté pour une même coordonnée.

Nous avons dédupliqué sur le triplet topic, partition et offset, puis écrit un nouveau snapshot Iceberg de 27 222 lignes, sans doublon. L’ancien snapshot a été conservé pour permettre un retour arrière. Les rapports antérieurs indiquaient 190 contrôles Silver réussis, 20 pour Gold et 17 pour Quarantine. Le run Airflow après réparation doit encore régénérer le rapport Bronze pour confirmer la validation Great Expectations sur le nouvel état.

## Diapositive 8 — Restitution métier : Streamlit

La page métier Streamlit lit un export issu de Gold. Sur l’export actuellement disponible, elle affiche 26 720 événements agrégés : 10 720 classés comme attaques et 16 000 comme bénins, soit environ 40,1 % d’attaques dans cet échantillon.

La page comprend des indicateurs, une évolution par fenêtre temporelle, une répartition par catégorie et un tableau des agrégats récents. L’interface a été vérifiée avec ces données et les pages Overview et Qualité se sont exécutées sans exception. Le conteneur dispose également d’un healthcheck qui indique qu’il répond.

Ces chiffres décrivent les données CIC-IDS2017 de la démonstration. Ils ne représentent pas la proportion d’attaques sur un réseau réel. La page Qualité expose aussi les rapports Great Expectations ; nous préciserons le résultat Bronze post-réparation seulement après le run correspondant.

## Diapositive 9 — Machine Learning hors ligne avec Spark MLlib

La partie Machine Learning entraîne trois configurations de Random Forest avec Spark MLlib. Avant l’apprentissage, le pipeline impute les valeurs manquantes, assemble les variables et utilise 77 caractéristiques. Les données sont séparées en 20 714 lignes d’entraînement et 5 012 lignes de test.

Les trois configurations comparent un modèle de base, une version réglée et une version pondérée pour tenir compte du déséquilibre entre les classes. La meilleure valeur de F1 pour la classe attaque dans les résultats enregistrés est 0,9924 ; le rappel correspondant est 0,9958. La matrice de confusion affichée vient du modèle pondéré.

Ces résultats mesurent une classification hors ligne sur un jeu de test. Ils ne prouvent pas une détection en direct sur Kafka. Les expériences sont suivies localement dans MLflow, mais le service MLflow n’est pas défini dans le Compose et le DAG Airflow n’entraîne pas ces modèles.

## Diapositive 10 — Airflow orchestre le pipeline de données

Le DAG `soc_stream_pipeline` suit un ordre précis : validation des fichiers, vérification de l’ingestion NiFi et Kafka, traitement Spark vers Iceberg, validation des couches Bronze, Silver, Gold et Quarantine, puis publication de l’export utilisé par Streamlit.

Airflow orchestre donc bien le chemin d’ingestion NiFi vers Kafka puis Spark borné, ainsi que les validations et l’export. En revanche, le DAG n’inclut pas l’entraînement Machine Learning ni les expériences MLflow ; il ne couvre donc pas le MLOps complet demandé par le cahier des charges.

Un run antérieur a réussi avant que le problème des doublons Bronze soit diagnostiqué. Après réparation, un nouveau run a été déclenché. Au dernier relevé utilisé pour le support, il était encore en cours. Il faudra actualiser l’interface Airflow et remplacer cette phrase par son état final avant la soutenance. Nous ne déclarons pas le DAG opérationnel de bout en bout avant un succès jusqu’à la publication du dashboard.

## Diapositive 11 — Supervision Prometheus et Grafana

Prometheus collecte les séries de métriques exposées par les exporters configurés. Grafana s’appuie sur Prometheus et provisionne des tableaux de bord pour visualiser la santé de la plateforme et les indicateurs Kafka.

Les interfaces locales sont accessibles sur les ports 9090 pour Prometheus et 3000 pour Grafana. Les services et leurs endpoints de santé ont répondu lors des vérifications. Il faut néanmoins distinguer cette disponibilité de la validation de chaque panneau, alerte et seuil métier : ces éléments doivent être montrés directement dans les interfaces le jour de la démonstration.

Enfin, Grafana sert surtout à la supervision technique de la plateforme. Les agrégats métier issus des tables Gold sont présentés dans Streamlit. Les deux interfaces répondent donc à des objectifs différents.

## Diapositive 12 — Parcours de démonstration

Pour une démonstration vidéo courte, je recommande de suivre le parcours représenté. Nous commençons par NiFi et montrons les processeurs du flux. Ensuite, nous vérifions le topic `nifi-network-events` dans Kafka.

Nous ouvrons Airflow pour présenter le DAG, son ordre de dépendance et l’état réel des tâches. Puis, nous passons dans Streamlit : d’abord la vue métier et ses indicateurs Gold, ensuite l’onglet des rapports de qualité. Nous terminons par Grafana et Prometheus en indiquant les métriques effectivement disponibles.

Pendant cette démonstration, il faut éviter de lancer un deuxième traitement Spark en parallèle du DAG. Les checkpoints et les offsets Kafka déterminent ce qui sera relu ; les manipuler sans plan pourrait réintroduire des doublons. Une interface accessible ne suffit pas à prouver toute la chaîne : il faut montrer aussi les résultats produits et l’état du run.

## Diapositive 13 — État vérifié et limites

À la préparation du support, plusieurs éléments étaient confirmés : Streamlit répondait à son healthcheck, affichait les agrégats Gold et rendait ses deux pages sans exception. Le rapport de réparation confirmait également le nouveau snapshot Bronze dédupliqué.

Le run Airflow lancé après cette réparation n’avait pas encore atteint un état final lors du dernier contrôle. Ses validations post-réparation et la publication finale du CSV restaient donc à confirmer. Dans le support, les statuts « en cours » et « à démontrer » sont intentionnels ; ils ne doivent être remplacés que par des preuves plus récentes.

Enfin, certaines briques apparaissent dans la documentation cible, mais ne sont pas des services exécutables présents dans Compose : c’est le cas de PostgreSQL et d’un serveur MLflow. Cette distinction entre cible architecturale et implémentation actuelle est essentielle pour évaluer honnêtement le projet.

## Diapositive 14 — Traçabilité au cahier des charges

Cette matrice reprend les exigences une par une. L’ingestion par NiFi et Kafka est partiellement prouvée par les tâches déjà exécutées et les messages présents dans le topic. Le Lakehouse Iceberg sur MinIO, les couches Medallion et les suites Great Expectations sont implémentés ; leur validation après réparation attend le run actuel.

L’analytics Gold est visible dans Streamlit à partir de l’export disponible. Le Machine Learning Spark MLlib et les métriques MLflow sont validés hors ligne, mais ils restent en dehors du DAG Airflow et du flux Kafka live. Les interfaces Streamlit, Grafana et Prometheus sont présentes ; les panneaux de monitoring doivent encore être montrés et vérifiés à l’écran.

Enfin, le catalogue de métadonnées, les mesures de sécurité formalisées et la conformité RGPD ne sont pas démontrés par les preuves consultées. Ils constituent des travaux à documenter ou à réaliser. Cette matrice permet au jury de voir rapidement ce qui est acquis, partiel ou encore ouvert.

## Diapositive 15 — Conclusion

Pour conclure, SOC-STREAM met en place les composants principaux d’un prototype décisionnel Big Data : ingestion NiFi et Kafka, traitement Spark borné, stockage Iceberg dans MinIO, contrôles de qualité, agrégats Gold, expérimentation ML hors ligne et interfaces de visualisation.

La correction Bronze a supprimé les répétitions tout en conservant l’ancien snapshot, et Streamlit affiche désormais des agrégats métier. La prochaine preuve décisive est la réussite du DAG après réparation, jusqu’à la publication finale du dashboard. La gouvernance, le volet RGPD et l’intégration du Machine Learning dans le workflow restent à traiter selon le niveau attendu.

Le prototype démontre ainsi une chaîne d’analyse et de classification sur CIC-IDS2017. Il ne constitue pas encore une détection opérationnelle d’attaques sur un réseau en direct. Merci pour votre attention, nous sommes prêts à répondre à vos questions.
