from pathlib import Path
import json
from PIL import Image, ImageDraw, ImageFont
from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
ASSETS = DOCS / "rapport_assets"
ASSETS.mkdir(exist_ok=True)
OUT = DOCS / "Rapport_Final_SOC_STREAM_v2.docx"
FONT = ImageFont.truetype("C:/Windows/Fonts/arial.ttf", 18)
BOLD = ImageFont.truetype("C:/Windows/Fonts/arialbd.ttf", 24)


def diagram(path, title, boxes, links, size=(1450, 760)):
    image = Image.new("RGB", size, "white")
    draw = ImageDraw.Draw(image)
    draw.text((35, 24), title, font=BOLD, fill="#163d56")
    for x1, y1, x2, y2 in links:
        draw.line((x1, y1, x2, y2), fill="#51758f", width=4)
        draw.polygon([(x2, y2), (x2-12, y2-7), (x2-12, y2+7)], fill="#51758f")
    for x, y, w, h, label in boxes:
        draw.rounded_rectangle((x, y, x+w, y+h), radius=16, fill="#eef5fa", outline="#24628a", width=3)
        lines = label.split("\n")
        for i, line in enumerate(lines):
            bb = draw.textbbox((0, 0), line, font=FONT)
            draw.text((x+(w-(bb[2]-bb[0]))/2, y+h/2-13*len(lines)+i*27), line, font=FONT, fill="#17354b")
    image.save(path)


diagram(ASSETS/"architecture_soc_stream.png", "Architecture SOC-STREAM — composants et flux", [
    (35,130,190,95,"CIC-IDS2017\nJSONL historique"),(270,130,190,95,"Apache NiFi\nlecture / publication"),
    (505,130,205,95,"Kafka\nnifi-network-events"),(755,130,220,95,"Spark Structured\nStreaming borné"),
    (1030,65,175,85,"Bronze\nIceberg / MinIO"),(1030,175,175,85,"Silver\nnettoyage / dédup."),
    (1030,285,175,85,"Gold\nagrégats"),(1250,175,165,100,"Streamlit\nVue métier / qualité"),
    (755,390,220,85,"Airflow DAG\nNiFi → Spark → GE"),(755,510,220,85,"Great Expectations\ncontrôles / rapports"),
    (270,440,240,95,"Prometheus + Grafana\nmonitoring technique"),
    (35,620,190,85,"Dataset préparé\nchemin ML offline"),(270,620,205,85,"Spark MLlib\nRandom Forest"),(520,620,190,85,"MLflow\ntracking local")
], [(225,178,270,178),(460,178,505,178),(710,178,755,178),(975,168,1030,108),(1117,150,1117,175),(1117,260,1117,285),(1205,327,1250,235),(865,225,865,390),(865,475,865,510),(225,660,270,660),(475,660,520,660)])
diagram(ASSETS/"pipeline_medallion.png", "Pipeline NiFi → Kafka → Spark → Medallion", [
    (40,130,220,95,"NiFi\nlecture JSONL"),(330,130,220,95,"Kafka\ntopic dédié"),(620,130,220,95,"Spark borné\ncheckpoint"),
    (920,55,210,85,"Bronze\nbrut + provenance"),(920,175,210,85,"Silver\ntypé / dédupliqué"),(920,295,210,85,"Gold\nagrégats métier"),
    (1210,175,190,95,"Streamlit\nconsultation"),(620,430,260,90,"Great Expectations\nvalidation des couches"),(330,430,220,90,"Airflow\nordonnancement")
], [(260,178,330,178),(550,178,620,178),(840,178,920,98),(1025,140,1025,175),(1025,260,1025,295),(1130,337,1210,222),(730,225,730,430),(840,470,920,220),(550,470,620,470)])

comparison = json.loads((ROOT/"ml/outputs/experiments_comparison.json").read_text(encoding="utf-8-sig"))
if isinstance(comparison, dict): comparison = comparison.get("runs", [])
metrics = [(r.get("run_name", "run"), r.get("metrics", {})) for r in comparison]
im = Image.new("RGB", (1120, 410), "white"); d = ImageDraw.Draw(im)
d.text((30, 25), "Spark MLlib — métriques du jeu de test CIC-IDS2017", font=BOLD, fill="#163d56")
for i, (name, m) in enumerate(metrics):
    y = 95 + i*95
    d.text((35,y+20),name,font=FONT,fill="#223344")
    for j,(key,color) in enumerate((("f1_attack","#2879a8"),("recall_attack","#49a784"))):
        value=float(m.get(key,0)); yy=y+j*35
        d.rectangle((270,yy,270+int(650*value),yy+24),fill=color)
        d.text((940,yy+2),f"{key}: {value:.4f}",font=FONT,fill="#223344")
im.save(ASSETS/"ml_metrics.png")

doc=Document(); sec=doc.sections[0]
sec.page_width=Inches(8.27); sec.page_height=Inches(11.69)
sec.top_margin=Inches(.82); sec.bottom_margin=Inches(.78); sec.left_margin=Inches(1.0); sec.right_margin=Inches(.85)
normal=doc.styles["Normal"]; normal.font.name="Cambria"; normal.font.size=Pt(11)
normal.paragraph_format.line_spacing=1.15; normal.paragraph_format.space_after=Pt(6)
normal.paragraph_format.alignment=WD_ALIGN_PARAGRAPH.JUSTIFY
for name,size in (("Heading 1",16),("Heading 2",13)):
    doc.styles[name].font.name="Cambria"; doc.styles[name].font.size=Pt(size)
    doc.styles[name].font.color.rgb=RGBColor(24,79,112)
    doc.styles[name].paragraph_format.keep_with_next=True
doc.styles["Caption"].font.name="Cambria"; doc.styles["Caption"].font.size=Pt(9)
sec.header.paragraphs[0].text="SOC-STREAM  |  Rapport technique"
f=sec.footer.paragraphs[0]; f.alignment=WD_ALIGN_PARAGRAPH.CENTER; f.add_run("Projet Big Data — 21 décembre 2026  |  ")
field=OxmlElement("w:fldSimple"); field.set(qn("w:instr"),"PAGE"); f._p.append(field)

def para(text="", style=None): return doc.add_paragraph(text, style=style)
def heading(text, level=1):
    if level == 1 and (text[:1].isdigit() or text.startswith("Références") or text.startswith("Annexe")):
        doc.add_page_break()
    doc.add_heading(text, level=level)
def bullets(items):
    for s in items: para(s,"List Bullet")
def table(headers, rows):
    t=doc.add_table(rows=1, cols=len(headers)); t.style="Light Shading Accent 1"
    for c, v in zip(t.rows[0].cells, headers): c.text=str(v)
    for row in rows:
        cells=t.add_row().cells
        for c,v in zip(cells,row): c.text=str(v)
def picture(path, width=6.7):
    p=doc.add_paragraph(); p.alignment=WD_ALIGN_PARAGRAPH.CENTER; p.add_run().add_picture(str(path),width=Inches(width))

p=doc.add_paragraph(); p.alignment=WD_ALIGN_PARAGRAPH.CENTER
r=p.add_run("\n\nSOC-STREAM\n"); r.bold=True; r.font.size=Pt(30); r.font.color.rgb=RGBColor(24,79,112)
r=p.add_run("Plateforme Big Data de détection d’intrusions réseau\n\nRapport technique\nArchitecture, implémentation et résultats\n\nVersion de livraison — 21 décembre 2026\n"); r.font.size=Pt(16)
para("Cas d’étude : classification du trafic réseau BENIGN / ATTACK à partir du dataset CIC-IDS2017.")
para("\nÉtablissement : ______________________________________________\nFilière : _____________________________________________________\nRéalisé par : _________________________________________________\nEncadré par : _________________________________________________\nAnnée universitaire : __________________________________________")
para("\nDocument structuré selon les conventions d’un rapport académique : résumé, mots-clés, introduction, chapitres numérotés, figures, tableaux, conclusion et références.")
doc.add_page_break()

heading("Résumé exécutif")
para("SOC-STREAM est un prototype Big Data orienté cybersécurité qui simule une ingestion d’événements réseau depuis CIC-IDS2017, les transporte par Apache NiFi et Kafka, les transforme avec Spark Structured Streaming dans un lakehouse Iceberg/MinIO et expose des agrégats dans Streamlit. Airflow définit un DAG de contrôle du flux NiFi vers les couches Medallion et les validations Great Expectations. Un chemin ML hors ligne entraîne plusieurs Random Forest avec Spark MLlib et enregistre les expérimentations avec MLflow.")
para("Le run rf_weighted obtient un F1 attaque de 0,9924 et un rappel attaque de 0,9958 sur le jeu de test interne au dataset préparé. Cela ne prouve pas une détection live sur un réseau réel. Le DAG existe dans le dépôt, mais son fonctionnement actuel n’est pas déclaré validé : Docker Engine n’était pas accessible pendant la préparation du document et aucun nouveau run n’a été déclenché.")
para("Mots-clés : Big Data, cybersécurité, détection d’intrusions, Kafka, NiFi, Spark, Iceberg, qualité des données, MLlib, orchestration.")
heading("Sommaire")
for x in ["Contexte et cahier des charges","Architecture retenue","Ingestion et couches Medallion","Qualité des données","Machine learning et MLflow","Orchestration et observabilité","Interfaces et preuves","Gouvernance et limites","Procédure de démonstration","Conclusion et travaux à compléter","Annexe — traçabilité du cahier des charges"]: para(x,"List Number")
doc.add_page_break()
heading("Introduction générale")
para("La transformation numérique conduit les organisations à collecter des volumes croissants d’événements, dont une partie peut signaler des activités réseau anormales. Leur exploitation suppose une chaîne qui assure le transport, la conservation, la préparation, la validation et la restitution des données. SOC-STREAM met en pratique ces étapes avec des technologies Big Data et de visualisation.")
para("Le périmètre associe le jeu historique CIC-IDS2017 à une simulation d’ingestion. Cette démarche permet de présenter le pipeline sans prétendre remplacer une sonde réseau. Le rapport suit le chemin de la donnée, détaille les choix techniques, rapporte les métriques du modèle et explicite les vérifications qui restent nécessaires avant de conclure au fonctionnement complet.")
para("Le premier chapitre présente le besoin et les objectifs; le deuxième expose l’architecture Kappa; les chapitres suivants détaillent l’ingestion Medallion, la qualité, le machine learning, l’orchestration, les interfaces et la gouvernance. La conclusion distingue les acquis documentés des travaux de validation à achever.")
doc.add_page_break()
heading("1. Contexte et cahier des charges")
para("Le projet répond au besoin d’une chaîne décisionnelle Big Data appliquée à l’analyse de trafic réseau étiqueté afin de distinguer BENIGN et ATTACK, calculer des indicateurs et présenter des éléments de surveillance.")
heading("1.1 Problématique",2)
para("Les volumes d’événements réseau rendent nécessaire une chaîne capable d’absorber, conserver, transformer et restituer les données de manière traçable. Dans le cadre académique, l’objectif est de relier les briques d’ingestion, de stockage, d’analyse et de visualisation, puis de mesurer la qualité de la classification. La question traitée est donc : comment construire un prototype distribué qui simule l’arrivée des événements et transforme ces données en indicateurs utiles à l’analyse d’intrusion ?")
heading("1.2 Objectifs et livrables",2)
para("Le travail vise une architecture de bout en bout, des scripts reproductibles, des validations de données, un tableau de bord et une démonstration. Le rapport documente les composants réellement visibles dans le dépôt ainsi que les limites de validation. La conformité aux attentes est résumée dans l’annexe de traçabilité.")
heading("Objectifs",2); bullets(["Ingestion et transport d’événements par NiFi et Kafka.","Stockage lakehouse organisé en Bronze, Silver et Gold.","Transformation et agrégation avec Spark; contrôles avec Great Expectations.","Classification avec Spark MLlib et suivi MLflow.","Orchestration déclarée avec Airflow; visualisation métier Streamlit et monitoring Prometheus/Grafana."])
heading("Périmètre des données",2); para("CIC-IDS2017 est historique. Les exemples JSONL sont publiés progressivement afin de simuler un flux. Le système ne collecte pas directement des paquets d’un réseau en production.")
heading("Choix Kappa et mode borné",2); para("Kafka sert de journal de transport et permet un rejeu dans les limites de rétention. Le traitement Spark est exécuté en mode borné/once pour faciliter une démonstration reproductible et limiter les ressources. Cela ne constitue pas un traitement continu permanent.")

heading("2. Architecture retenue"); picture(ASSETS/"architecture_soc_stream.png")
para("Figure 1 — Vue logique. Le chemin ML hors ligne est séparé du flux NiFi → Kafka → Spark : l’entraînement présenté n’est pas intégré au DAG et ne score pas les événements en direct.")
table(["Composant","Responsabilité"],[["NiFi","Lecture des JSONL préparés et publication vers Kafka."],["Kafka","Transport; topic suivi par le DAG : nifi-network-events."],["Spark","Consommation en mode borné, transformations et écriture des couches."],["Iceberg / MinIO","Tables lakehouse et stockage objet."],["Airflow","Contrôle d’entrées, vérification ingestion, tâche Spark et validations."],["Great Expectations","Règles de qualité et rapports par couche."],["Streamlit","Vue métier et rapports qualité."],["Prometheus / Grafana","Collecte et visualisation de métriques techniques configurées."],["Spark MLlib / MLflow","Entraînement offline Random Forest et journalisation d’expériences."]])
heading("2.1 Justification des choix",2)
para("Le choix Kappa repose sur Kafka comme journal de messages et sur un traitement Spark commun pour les événements. Il évite de maintenir deux logiques métier distinctes dans le prototype. Le rejeu reste conditionné par les offsets, la rétention du topic et les checkpoints Spark. Le mode borné réduit la charge pendant les démonstrations et rend l’exécution plus contrôlable, au prix d’une actualisation par lancement plutôt que d’un service continu.")
heading("2.2 Flux de données",2)
para("Le chemin principal part des fichiers JSONL préparés, passe par les processeurs NiFi, puis aboutit dans le topic Kafka nifi-network-events. Spark lit ce topic, écrit les données dans Iceberg sur MinIO et alimente progressivement les couches Bronze, Silver et Gold. Airflow vérifie les préconditions et enchaîne les tâches; les résultats de qualité sont consultés dans Streamlit. Le modèle ML constitue un chemin d’expérimentation séparé.")

heading("3. Ingestion et traitement Medallion"); picture(ASSETS/"pipeline_medallion.png")
para("Figure 2 — Enchaînement de traitement documenté. Airflow pilote la vérification NiFi/Kafka, Spark borné et les validations.")
heading("Bronze",2); para("Bronze conserve les événements reçus avec le contexte technique de traçabilité, notamment source et coordonnées Kafka lorsqu’elles sont disponibles. Le rapport de réparation documente 54 044 lignes avant, 27 222 clés uniques et 26 822 doublons. Après réparation : 27 222 lignes, zéro doublon et zéro conflit. Le snapshot Iceberg antérieur a été conservé selon ce rapport.")
para("La présence d’une provenance permet d’associer une ligne à son origine et de diagnostiquer les rejoués. Les coordonnées topic, partition et offset forment une clé technique particulièrement utile : deux lectures de la même coordonnée ne doivent pas produire deux événements distincts dans la table. Les compteurs de réparation présentés sont tirés du rapport local, et ne constituent pas à eux seuls une exécution fraîche du pipeline complet.")
heading("Silver",2); para("Silver normalise les colonnes et types, traite les valeurs invalides, déduplique et conserve `source_file`. Les scripts de backfill/réparation et rapports GE existent. Les résultats antérieurs ne sont pas présentés comme une validation fraîche après réparation.")
para("Une transformation vers Silver doit préserver les champs nécessaires à l’analyse et à l’audit. Les valeurs nulles ou non finies nécessitent une règle explicite : correction lorsqu’elle est justifiée, quarantaine lorsqu’elle n’est pas interprétable, ou rejet documenté. La colonne source_file complète les coordonnées Kafka en donnant une provenance lisible du fichier simulé.")
heading("Gold",2); para("Le fichier local dashboard/data/gold_summary.csv contient neuf catégories pour une fenêtre, soit 26 720 événements : 10 720 ATTACK et 16 000 BENIGN. C’est un instantané de démonstration, pas une preuve de rafraîchissement live.")
para("Gold transforme les enregistrements détaillés en mesures adaptées à la consultation métier : événements par classe, volume d’attaques et proportion observée. La fenêtre fournie dans l’instantané permet une lecture rapide par catégorie. Pour une exploitation opérationnelle, il faudrait préciser le rythme de mise à jour, la définition de chaque indicateur et le traitement des retards d’événements.")

heading("4. Qualité des données")
para("Great Expectations vérifie notamment colonnes, types, nulls, plages et unicité. Les sorties CSV alimentent la page Qualité de Streamlit. Aucune interface web native Great Expectations n’est revendiquée.")
heading("4.1 Contrôles et gestion des rejets",2)
para("Les attentes sont organisées par couche. Les contrôles de schéma détectent les colonnes absentes ou mal ordonnées; les règles de complétude cherchent les valeurs nulles dans les champs indispensables; les contrôles de types et de plages identifient les valeurs qui empêchent l’analyse; enfin, les contraintes d’unicité repèrent les doublons. Une ligne non conforme peut être isolée dans Quarantine avec un motif explicite pour éviter sa disparition silencieuse.")
table(["Couche","Preuve","Réserve"],[["Bronze","rapport CSV et réparation JSON","Le rapport de validation peut précéder la réparation; relancer avant conclusion."],["Silver","rapport CSV et scripts de réparation/backfill","Établir une validation postérieure à la dernière modification."],["Gold","rapport CSV","Confirmer date et fraîcheur avant diffusion."],["Quarantine","rapport CSV","Contrôles de rejets documentés."]])
para("Pour la remise, joindre les résultats fraîchement produits avec horodatage et conserver les statuts réellement observés.")
heading("4.2 Lecture des résultats",2)
para("Un rapport de validation est lié à un état précis des données. Après une réparation, le rapport historique ne suffit plus : il faut rejouer la suite sur l’état corrigé et archiver le nouvel export. Les compteurs, dates d’exécution, nom de la table et statut global devraient accompagner toute capture ou affirmation de réussite. Cette discipline évite de confondre présence d’un test dans le code avec réussite observée sur les données courantes.")

heading("5. Machine learning et MLflow")
para("Le module prépare un split train/test stratifié, sélectionne 77 variables numériques, impute les valeurs manquantes à partir du train et compare trois Random Forest Spark MLlib : baseline, tuned et weighted. MLflow journalise paramètres, métriques et artefacts. Selon ml/README.md, le tracking local utilise SQLite; l’entraînement n’est pas orchestré par le DAG Airflow.")
picture(ASSETS/"ml_metrics.png",6.5)
para("Figure 3 — Métriques issues de ml/outputs/experiments_comparison.json; F1 et rappel concernent ATTACK.")
table(["Run","Accuracy","F1 attaque","Rappel attaque","ROC-AUC"],[[name,f"{m.get('accuracy',0):.4f}",f"{m.get('f1_attack',0):.4f}",f"{m.get('recall_attack',0):.4f}",f"{m.get('roc_auc',0):.4f}"] for name,m in metrics])
para("Pour rf_weighted, la matrice de confusion consignée donne TN=3089, FP=21, FN=8, TP=1894 sur 5 012 exemples. Ces scores concernent le split local CIC-IDS2017. Ils ne démontrent pas la généralisation à d’autres environnements ni la détection live. Le scoring de six exemples ne constitue pas un détecteur temps réel.")
heading("5.1 Préparation des caractéristiques",2)
para("Le pipeline exploite des caractéristiques numériques de flux, par exemple des durées, volumes, compteurs de paquets et statistiques de tailles ou d’intervalles. L’imputation est ajustée dans la chaîne d’apprentissage et les données sont séparées en ensembles d’entraînement et de test. Il faut conserver la même préparation au scoring pour que les colonnes et leur ordre correspondent au modèle appris. Le label constitue la cible, et ne doit pas devenir une caractéristique d’entrée.")
heading("5.2 Interprétation",2)
para("Le F1 attaque combine précision et rappel, et le rappel attaque mesure la part des attaques du jeu de test reconnues. Ici le rappel élevé s’accompagne de quelques faux positifs et faux négatifs. Un résultat proche de 1 sur un jeu interne ne garantit pas la performance face à des attaques inconnues, aux changements de distribution ou aux données collectées par un autre capteur. Une validation temporelle et externe est une suite naturelle du travail.")

heading("6. Orchestration et observabilité")
heading("DAG Airflow",2); para("Le DAG `soc_stream_pipeline` définit : validation des JSONL, vérification/démarrage des processeurs NiFi et présence d’événements Kafka, traitement Spark vers Iceberg avec `--once`, validations Bronze/Silver/Gold/Quarantine et publication d’un instantané dashboard. ML training et MLflow n’y apparaissent pas. Sans run récent réussi, l’opérationnalité du DAG reste à démontrer.")
heading("Prometheus et Grafana",2); para("Le dépôt contient la configuration Prometheus, des alertes, le provisioning Grafana et deux dashboards JSON (platform-health et kafka-overview). Cela prouve la configuration versionnée, pas que chaque dashboard est actuellement chargé ni que ses séries sont peuplées.")
heading("6.1 Dépendances et échecs",2)
para("Le DAG exprime des dépendances séquentielles : les entrées sont contrôlées avant de vérifier NiFi et Kafka; Spark ne démarre qu’après ces contrôles; les validations sont postérieures à l’écriture. Cette structure aide à localiser un échec, mais un statut vert du scheduler seul ne prouve pas que les données sont arrivées jusqu’à Gold. Le compte rendu de démonstration doit indiquer le statut de chaque tâche, pas seulement celui du DAG.")
para("Airflow orchestre le traitement ponctuel borné; il n’est pas présenté comme le moteur qui maintient un stream Spark permanent. L’entraînement MLflow reste séparé. Une intégration future peut ajouter une tâche d’entraînement planifiée, avec versionnement du dataset, enregistrement des métriques et promotion explicite d’un modèle, mais cette capacité ne fait pas partie de l’exécution constatée ici.")

heading("7. Interfaces et captures")
para("Streamlit comprend une vue métier et une page de rapports Great Expectations. Compose définit aussi NiFi, Airflow, MinIO Console, Prometheus et Grafana. Pendant la préparation, Docker Engine ne répondait pas (pipe `docker_engine` absent); aucune capture actuelle d’interface en fonctionnement n’a pu être produite. Les figures du rapport sont des diagrammes et un graphique dérivé des métriques ML, pas des captures d’écran d’interfaces.")
table(["Capture réelle à insérer","Éléments visibles"],[["NiFi","Flow SOC-STREAM et processeurs actifs."],["Kafka","Topic nifi-network-events et messages/offsets."],["Airflow","DAG, graphe de tâches et dernier run réussi."],["MinIO","Buckets/tables ou objets Bronze, Silver, Gold; secrets masqués."],["Streamlit","Vue métier et page qualité."],["Prometheus","Targets UP et requête/graphique Kafka exporter."],["Grafana","Dashboard platform-health ou kafka-overview peuplé."],["Great Expectations","Page Streamlit qualité et rapports horodatés; terminal en complément."]])
para("Pour chaque capture, montrer l’interface réellement ouverte, masquer les identifiants/secrets et ajouter une légende avec date/heure et résultat observé. Insérer les captures avant l’export PDF.")
heading("7.1 Captures et reproductibilité",2)
para("Les captures doivent être prises après le démarrage complet des services. La page Airflow doit afficher le DAG et le dernier run; Kafka doit montrer le topic réellement utilisé; MinIO doit rendre visibles les objets ou tables de démonstration; Streamlit doit montrer une vue métier dont les chiffres correspondent à l’instantané Gold. Prometheus et Grafana doivent présenter des séries réellement reçues et non uniquement des dashboards vides.")
para("L’interface NiFi permet de documenter le chemin d’ingestion et l’état des processeurs. Une capture utile doit cadrer le nom des processeurs, leur état et, si disponible, le compteur de FlowFiles. Pour la confidentialité, il faut masquer les tokens, mots de passe, variables d’environnement et informations de compte. Les captures servent de preuves visuelles complémentaires, sans remplacer les journaux et rapports d’exécution.")

heading("8. Gouvernance, sécurité et limites")
bullets(["CIC-IDS2017 est historique; l’ingestion simule un flux et n’observe pas un réseau réel.","Compose utilise des variables d’environnement; exclure `.env`, mots de passe et tokens du rapport et des captures.","Les ports configurés sont liés à loopback dans Compose; ceci ne remplace pas une politique de sécurité de production.","Provenance et transformations sont documentées; un catalogue et une démarche RGPD complète restent à formaliser si attendus comme fonctionnalités effectives.","Le mode borné, la mémoire locale, la rétention Kafka et les checkpoints sont des contraintes du prototype."])
heading("8.1 Confidentialité et conformité",2)
para("Le jeu de données utilisé est destiné à l’expérimentation et ne doit pas être assimilé à des données actuelles d’utilisateurs. Pour un déploiement réel, il faudrait inventorier les champs, justifier leur finalité, minimiser les données conservées, définir une durée de rétention, restreindre les accès et documenter les traitements. Le rapport décrit cette démarche comme un point de gouvernance à formaliser, et non comme une certification juridique acquise.")
heading("8.2 Limites techniques",2)
para("L’environnement local et les ressources disponibles imposent des limites de mémoire, de stockage, de débit et de disponibilité. Les checkpoints assurent une reprise cohérente uniquement si l’application reprend avec une source et une configuration compatibles. Les données historiques simulées ne reproduisent ni les délais, ni les erreurs, ni le bruit d’une télémétrie réseau réelle. Ces limites doivent guider les conclusions de la démonstration.")

heading("9. Procédure de démonstration")
para("Depuis PowerShell à la racine du dépôt, vérifier l’état des services avant d’ouvrir les interfaces. Ne pas déclencher le DAG avant que Kafka, NiFi et MinIO soient disponibles.")
for command in ["docker compose ps","http://localhost:8443/nifi","http://localhost:8080","http://localhost:8501","http://localhost:9001","http://localhost:9090","http://localhost:3000"]:
    q=para(); q.paragraph_format.left_indent=Inches(.25); r=q.add_run(command); r.font.name="Consolas"; r.font.size=Pt(9)
para("Présenter le dernier run Airflow avec ses tâches, vérifier les données du topic nifi-network-events, les couches Iceberg et les rapports GE, puis montrer Streamlit et les dashboards. N’inscrire aucun mot de passe dans le document.")
heading("9.1 Scénario de narration",2)
para("La démonstration peut suivre l’événement dans l’ordre : présenter les fichiers sources et le flow NiFi, confirmer l’arrivée dans Kafka, expliquer le lancement Spark borné, puis parcourir Bronze, Silver et Gold. Montrer ensuite les validations et le DAG Airflow. Terminer par les indicateurs Streamlit, la supervision Grafana/Prometheus et les résultats ML hors ligne en rappelant qu’ils sont calculés sur CIC-IDS2017.")
heading("9.2 Éléments de preuve à conserver",2)
para("Conserver l’heure de capture, le statut des services, l’identifiant du run Airflow, les journaux de tâche, les versions des rapports de qualité et les métriques ML utilisées. Cela permet au jury de relier les visuels aux artefacts du dépôt et de distinguer une interface disponible d’un traitement complet effectivement réussi.")

heading("10. Conclusion et travaux à compléter")
para("Le dépôt assemble un prototype Kappa cohérent : NiFi et Kafka pour l’ingestion, Spark borné et Iceberg/MinIO pour le traitement, contrôles de qualité, Streamlit, DAG Airflow, configurations Prometheus/Grafana et module ML Spark MLlib suivi avec MLflow. Les artefacts démontrent des implémentations et résultats historiques, mais pas l’état courant de chaque interface ni la réussite fraîche du DAG.")
bullets(["Démarrer les services et ajouter les captures réelles dans la section 7.","Exécuter une seule fois le DAG sur données bornées et joindre son ID, heure, statut final et état des tâches.","Régénérer les rapports GE après réparation Bronze.","Confirmer la fraîcheur Gold/Streamlit.","Compléter les noms, établissement, encadrant, références au cahier des charges et contributions individuelles.","Exporter en PDF après insertion des captures et relecture de pagination."])
heading("Perspectives",2)
para("Les suites recommandées sont une validation sur données temporelles ou externes, un véritable scénario de rejeu Kafka, l’automatisation des validations post-traitement, l’intégration contrôlée de MLflow à Airflow et une politique de rétention documentée. La surveillance métier des alertes pourra être enrichie lorsque le scoring sera relié au flux de manière explicitement testée.")

heading("Références et artefacts du projet")
bullets(["Cahier des charges Processus Décisionnel Big Data, document fourni par l’équipe projet.","Apache Kafka, documentation officielle : https://kafka.apache.org/documentation/.","Apache Spark, documentation Structured Streaming et MLlib : https://spark.apache.org/docs/latest/.","Apache Airflow, documentation officielle : https://airflow.apache.org/docs/.","Apache Iceberg, documentation officielle : https://iceberg.apache.org/docs/latest/.","Great Expectations, documentation officielle : https://docs.greatexpectations.io/.","MLflow, documentation officielle : https://mlflow.org/docs/latest/.","Artefacts locaux utilisés : orchestration/dags/soc_stream_pipeline.py; streaming/stream_processor.py; data_quality/reports; ml/outputs/experiments_comparison.json; dashboard/data/gold_summary.csv; docker-compose.yml."])

heading("Annexe — Traçabilité du cahier des charges")
table(["Exigence","Élément du projet","Preuve / réserve"],[["Ingestion streaming","NiFi → Kafka","Simulation CIC-IDS2017; topic suivi par DAG."],["Lakehouse Medallion","Spark + Iceberg + MinIO","Code et artefacts locaux; vérifier runtime."],["Qualité","Great Expectations","Suites/rapports disponibles; actualiser post-réparation."],["Analyse","Agrégats Gold","Instantané CSV présent; fraîcheur à confirmer."],["MLlib et features","Random Forest, imputation, 77 variables","Métriques offline dans outputs."],["Airflow / MLflow","DAG et runs locaux","MLflow n’est pas dans le DAG; DAG à valider par run frais."],["Dashboard métier","Streamlit","Deux vues codées; joindre capture runtime."],["Monitoring","Prometheus / Grafana","Provisioning présent; joindre captures runtime."],["Gouvernance","Provenance et variables secrètes","Catalogue et démarche RGPD complète à formaliser."]])

doc.save(OUT)
print(OUT)
