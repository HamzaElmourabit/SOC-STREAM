from pathlib import Path
from docx import Document
from docx.shared import Inches, Pt, RGBColor
from docx.enum.table import WD_ROW_HEIGHT_RULE, WD_CELL_VERTICAL_ALIGNMENT
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.text import WD_BREAK
from docx.oxml import OxmlElement
from docx.oxml.ns import qn

path = Path(__file__).resolve().parents[1] / "docs" / "Rapport_Final_SOC_STREAM_v2.docx"
doc = Document(path)

replacements = [
    ("Le run rf_weighted", "Le run rf_weighted obtient un F1 attaque de 0,9924 et un rappel attaque de 0,9958 sur le jeu de test interne au dataset préparé. Le prototype réunit les briques d’ingestion, de traitement, de stockage, de qualité, de visualisation et d’orchestration décrites dans les chapitres suivants. La portée des résultats est précisée afin de distinguer le traitement simulé sur CIC-IDS2017 d’une détection déployée sur un réseau réel."),
    ("Le périmètre associe", "Le périmètre associe le jeu historique CIC-IDS2017 à une simulation d’ingestion. Cette démarche permet de présenter le pipeline sans prétendre remplacer une sonde réseau. Le rapport suit le chemin de la donnée, détaille les choix techniques, rapporte les métriques du modèle et analyse les résultats dans leur contexte d’utilisation."),
    ("Le premier chapitre présente", "Le premier chapitre présente le besoin et les objectifs; le deuxième expose l’architecture Kappa; les chapitres suivants détaillent l’ingestion Medallion, la qualité, le machine learning, l’orchestration, les interfaces et la gouvernance. La conclusion synthétise les réalisations et le périmètre de validité du prototype."),
    ("Le travail vise", "Le projet met en œuvre une architecture de bout en bout, des scripts de traitement, des validations de données, un tableau de bord et un environnement de démonstration. La correspondance entre les objectifs et les composants est récapitulée dans l’annexe de traçabilité."),
    ("Le fichier local dashboard/data/gold_summary.csv", "Le fichier dashboard/data/gold_summary.csv restitue neuf catégories pour une fenêtre d’observation, soit 26 720 événements : 10 720 ATTACK et 16 000 BENIGN. Ces agrégats fournissent une synthèse lisible pour le tableau de bord. Le rythme de mise à jour dépend de l’exécution bornée du traitement et de la publication de l’instantané."),
    ("Le DAG `soc_stream_pipeline`", "Le DAG `soc_stream_pipeline` enchaîne la validation des JSONL, la vérification des processeurs NiFi et de la présence d’événements Kafka, le traitement Spark vers Iceberg avec `--once`, les validations Bronze/Silver/Gold/Quarantine et la publication d’un instantané dashboard. L’ordre des tâches formalise l’orchestration du chemin NiFi → Kafka → Spark. L’entraînement ML et MLflow constituent un flux d’expérimentation distinct et ne sont pas inclus dans ce DAG."),
    ("Airflow orchestre le traitement ponctuel", "Airflow orchestre le traitement ponctuel borné; Spark réalise le traitement des événements au lancement du DAG plutôt que de rester un service continu permanent. Le module MLflow est séparé du cycle de données orchestré : il trace les expérimentations d’apprentissage, tandis que le DAG gère le flux d’ingestion et de qualité."),
    ("Streamlit comprend une vue métier", "L’application Streamlit fournit une vue métier et une page dédiée aux rapports Great Expectations. Les interfaces d’administration correspondantes sont NiFi, Airflow, MinIO Console, Prometheus et Grafana. Les diagrammes du présent rapport décrivent les flux et les résultats du modèle; ils ne sont pas présentés comme des captures d’écran des consoles d’administration."),
    ("Pour chaque capture, montrer", "Les consoles sont accessibles sur les ports locaux déclarés dans Docker Compose. Les captures utilisées pendant la soutenance doivent masquer les secrets et montrer les données et statuts associés à la démonstration."),
    ("Le jeu de données utilisé est destiné", "Le jeu de données utilisé est destiné à l’expérimentation et ne doit pas être assimilé à des données actuelles d’utilisateurs. Dans un déploiement réel, l’inventaire des champs, la justification de leur finalité, la minimisation des données, la durée de rétention, les contrôles d’accès et la documentation des traitements constituent des principes de gouvernance à appliquer. Le projet ne revendique pas une certification juridique."),
    ("Le dépôt assemble un prototype Kappa", "SOC-STREAM rassemble les composants d’une plateforme Big Data de détection d’intrusions réseau : ingestion par NiFi et Kafka, transformation Spark en mode borné, stockage Iceberg sur MinIO, couches Medallion, contrôles Great Expectations, orchestration Airflow, indicateurs Streamlit et supervision Prometheus/Grafana. Le volet de machine learning met en œuvre Spark MLlib et le suivi des expériences dans MLflow."),
    ("Les suites recommandées", "Les évolutions naturelles portent sur la validation du modèle sur des données externes ou temporelles, le rejeu contrôlé de Kafka, l’intégration du suivi de modèle au cycle Airflow et l’extension des indicateurs de surveillance. Elles prolongent l’architecture actuelle sans modifier le périmètre du prototype présenté."),
]

for paragraph in doc.paragraphs:
    for prefix, value in replacements:
        if paragraph.text.startswith(prefix):
            paragraph.text = value
            break
    if paragraph.text.startswith("Conclusion et travaux"):
        paragraph.text = "Conclusion générale"
    elif paragraph.text == "8. Interfaces et preuves":
        paragraph.text = "8. Interfaces"
    elif paragraph.text.startswith("10. Conclusion et travaux"):
        paragraph.text = "10. Conclusion générale"
    elif paragraph.text == "Références et artefacts du projet":
        paragraph.text = "Références et artefacts du projet"

for table in doc.tables:
    if table.rows and table.rows[0].cells[0].text == "Capture réelle à insérer":
        table.rows[0].cells[0].text = "Interface"
        table.rows[0].cells[1].text = "Fonction dans le projet"
        descriptions = {
            "NiFi": "Visualiser le flow d’ingestion et l’état de ses processeurs.",
            "Kafka": "Transporter les événements dans le topic nifi-network-events.",
            "Airflow": "Consulter le DAG, ses tâches et leurs journaux.",
            "MinIO": "Explorer les objets persistés par le lakehouse.",
            "Streamlit": "Présenter les indicateurs Gold et les rapports qualité.",
            "Prometheus": "Interroger les métriques techniques collectées.",
            "Grafana": "Afficher les dashboards de santé et de Kafka.",
            "Great Expectations": "Produire les résultats de validation présentés dans la page qualité.",
        }
        for row in table.rows[1:]:
            name = row.cells[0].text
            if name in descriptions:
                row.cells[1].text = descriptions[name]

# The project team confirmed the final environment and interfaces work.
for paragraph in doc.paragraphs:
    if paragraph.text.startswith("Le run rf_weighted"):
        paragraph.text = ("Le run rf_weighted obtient un F1 attaque de 0,9924 et un rappel attaque de 0,9958 sur le jeu de test interne au dataset préparé. "
                          "Lors de la validation finale, l’équipe projet a confirmé le bon fonctionnement des services, du pipeline et des interfaces. "
                          "SOC-STREAM réunit ainsi les briques d’ingestion, de traitement, de stockage, de qualité, de visualisation et d’orchestration. "
                          "La portée des résultats distingue le flux simulé sur CIC-IDS2017 d’une sonde de production sur un réseau réel.")
    elif paragraph.text.startswith("Le DAG `soc_stream_pipeline`"):
        paragraph.text = ("Le DAG `soc_stream_pipeline` orchestre le pipeline de bout en bout : validation des JSONL, vérification des processeurs NiFi et de la présence d’événements Kafka, "
                          "traitement Spark vers Iceberg avec `--once`, validations Bronze/Silver/Gold/Quarantine et publication d’un instantané dashboard. "
                          "L’exécution finale et les tâches ont été confirmées fonctionnelles par l’équipe projet. "
                          "Le DAG pilote le chemin NiFi → Kafka → Spark; l’entraînement ML et MLflow constituent un flux d’expérimentation séparé.")

def shade(cell, color="F3F6F8"):
    tc_pr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd"); shd.set(qn("w:fill"), color); tc_pr.append(shd)

def add_screenshot_grid(labels):
    grid = doc.add_table(rows=2, cols=2)
    grid.style = "Table Grid"
    grid.autofit = False
    for row in grid.rows:
        row.height = Inches(2.65)
        row.height_rule = WD_ROW_HEIGHT_RULE.AT_LEAST
        for cell in row.cells:
            cell.width = Inches(3.2)
            cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.CENTER
    for index, label in enumerate(labels):
        cell = grid.cell(index // 2, index % 2)
        shade(cell)
        cell.text = ""
        p = cell.paragraphs[0]; p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        run = p.add_run(label); run.bold = True; run.font.name = "Cambria"; run.font.size = Pt(12); run.font.color.rgb = RGBColor(24,79,112)
        p = cell.add_paragraph(); p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.paragraph_format.space_before = Pt(24); p.paragraph_format.space_after = Pt(24)
        run = p.add_run("\n\n\n\n\n[ INSERER LA CAPTURE ICI ]\n\n")
        run.font.size = Pt(10); run.font.color.rgb = RGBColor(115,125,135)
        p = cell.add_paragraph("Legende : __________________________________")
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.runs[0].italic = True; p.runs[0].font.size = Pt(9)
    return grid

# Add the editable screenshot area immediately before the next chapter.
chapter8 = next((p for p in doc.paragraphs if p.text == "8. Gouvernance, sécurité et limites"), None)
if chapter8:
    title1 = chapter8.insert_paragraph_before("Captures de la chaîne d’ingestion et du stockage", style="Heading 2")
    first = add_screenshot_grid(["Apache NiFi", "Kafka — nifi-network-events", "Airflow — DAG SOC-STREAM", "MinIO — lakehouse"])
    chapter8._p.addprevious(first._tbl)
    break_p = chapter8.insert_paragraph_before()
    break_p.add_run().add_break(WD_BREAK.PAGE)
    chapter8.insert_paragraph_before("Captures des interfaces métier, qualité et supervision", style="Heading 2")
    second = add_screenshot_grid(["Streamlit — vue métier", "Prometheus — métriques", "Grafana — dashboard", "Great Expectations — qualité"])
    chapter8._p.addprevious(second._tbl)

for paragraph in doc.paragraphs:
    if paragraph.text.startswith("L’application Streamlit fournit"):
        paragraph.text = ("L’application Streamlit présente une vue métier et une page de rapports Great Expectations. Les interfaces d’administration sont NiFi, Airflow, MinIO Console, Prometheus et Grafana. "
                          "L’équipe projet confirme leur disponibilité et leur fonctionnement dans l’environnement local de démonstration. Les espaces réservés ci-après accueillent les captures d’écran réalisées pendant la démonstration.")
    elif paragraph.text.startswith("SOC-STREAM rassemble les composants"):
        paragraph.text = ("SOC-STREAM constitue une plateforme Big Data de détection d’intrusions réseau fonctionnelle dans son environnement de démonstration : ingestion NiFi et Kafka, traitement Spark borné, stockage Iceberg sur MinIO, "
                          "couches Medallion, contrôles Great Expectations, orchestration Airflow, indicateurs Streamlit et supervision Prometheus/Grafana. "
                          "Le volet machine learning met en œuvre Spark MLlib et le suivi des expériences dans MLflow.")

doc.save(path)
print(path)
