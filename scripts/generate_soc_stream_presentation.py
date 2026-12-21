"""Build the French SOC-STREAM defence deck from verified project artifacts."""

from __future__ import annotations

import json
from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.util import Inches, Pt


ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "docs" / "Presentation_SOC_STREAM_blanc.pptx"
ML_RUNS = json.loads((ROOT / "ml" / "outputs" / "experiments_comparison.json").read_text(encoding="utf-8"))

NAVY = RGBColor(255, 255, 255)
PANEL = RGBColor(242, 246, 250)
PANEL_2 = RGBColor(225, 235, 245)
WHITE = RGBColor(20, 36, 56)
MUTED = RGBColor(73, 91, 111)
TEAL = RGBColor(0, 112, 96)
BLUE = RGBColor(31, 91, 153)
AMBER = RGBColor(143, 86, 0)
RED = RGBColor(174, 45, 62)
GREEN = RGBColor(27, 119, 75)
FONT = "Aptos"

prs = Presentation()
prs.slide_width = Inches(13.333)
prs.slide_height = Inches(7.5)
blank = prs.slide_layouts[6]


def textbox(slide, x, y, w, h, text, size=18, color=WHITE, bold=False,
            align=PP_ALIGN.LEFT, valign=MSO_ANCHOR.TOP, margin=0.03):
    shape = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = shape.text_frame
    tf.clear()
    tf.word_wrap = True
    tf.margin_left = tf.margin_right = Inches(margin)
    tf.margin_top = tf.margin_bottom = Inches(margin)
    tf.vertical_anchor = valign
    p = tf.paragraphs[0]
    p.alignment = align
    run = p.add_run()
    run.text = text
    run.font.name = FONT
    run.font.size = Pt(size)
    run.font.bold = bold
    run.font.color.rgb = color
    return shape


def rect(slide, x, y, w, h, fill, radius=True, line=None):
    kind = MSO_SHAPE.ROUNDED_RECTANGLE if radius else MSO_SHAPE.RECTANGLE
    shape = slide.shapes.add_shape(kind, Inches(x), Inches(y), Inches(w), Inches(h))
    shape.fill.solid()
    shape.fill.fore_color.rgb = fill
    shape.line.fill.background() if line is None else None
    if line is not None:
        shape.line.color.rgb = line
        shape.line.width = Pt(1)
    return shape


def bullet_list(slide, x, y, w, h, items, size=18, color=WHITE, gap=10):
    shape = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    tf = shape.text_frame
    tf.clear()
    tf.word_wrap = True
    tf.margin_left = Inches(0.04)
    tf.margin_right = Inches(0.04)
    tf.margin_top = Inches(0.02)
    for i, item in enumerate(items):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.text = item
        p.level = 0
        p.space_after = Pt(gap)
        p.font.name = FONT
        p.font.size = Pt(size)
        p.font.color.rgb = color
        p.bullet = True
    return shape


def base(title, section, source, notes, duration):
    slide = prs.slides.add_slide(blank)
    slide.background.fill.solid()
    slide.background.fill.fore_color.rgb = NAVY
    rect(slide, 0.55, 0.45, 0.12, 0.42, TEAL, radius=False)
    textbox(slide, 0.82, 0.40, 11.95, 0.24, section.upper(), 10, TEAL, True)
    textbox(slide, 0.82, 0.72, 11.9, 0.62, title, 27, WHITE, True)
    rect(slide, 0.82, 1.42, 11.7, 0.015, PANEL_2, radius=False)
    textbox(slide, 0.82, 7.12, 10.8, 0.18, source, 8, MUTED)
    textbox(slide, 12.0, 7.08, 0.45, 0.22, f"{len(prs.slides):02d}", 9, MUTED, align=PP_ALIGN.RIGHT)
    slide.notes_slide.notes_text_frame.text = f"Durée indicative : {duration}.\n\n{notes}"
    return slide


def card(slide, x, y, w, h, heading, body, accent=TEAL, body_size=15):
    rect(slide, x, y, w, h, PANEL)
    rect(slide, x, y, 0.07, h, accent, radius=False)
    textbox(slide, x + 0.22, y + 0.16, w - 0.42, 0.36, heading, 17, accent, True)
    textbox(slide, x + 0.22, y + 0.61, w - 0.42, h - 0.76, body, body_size, WHITE)


def arrow(slide, x, y, direction="→", color=TEAL, size=22):
    textbox(slide, x, y, 0.28, 0.35, direction, size, color, True, align=PP_ALIGN.CENTER)


def add_table(slide, x, y, w, h, headers, rows, widths=None, font=11):
    table = slide.shapes.add_table(len(rows) + 1, len(headers), Inches(x), Inches(y), Inches(w), Inches(h)).table
    if widths:
        for col, width in zip(table.columns, widths):
            col.width = Inches(width)
    for r, values in enumerate([headers, *rows]):
        for c, value in enumerate(values):
            cell = table.cell(r, c)
            cell.text = str(value)
            cell.margin_left = cell.margin_right = Inches(0.08)
            cell.margin_top = cell.margin_bottom = Inches(0.04)
            cell.fill.solid()
            cell.fill.fore_color.rgb = PANEL_2 if r == 0 else (PANEL if r % 2 else RGBColor(15, 28, 47))
            for p in cell.text_frame.paragraphs:
                p.font.name = FONT
                p.font.size = Pt(font + (1 if r == 0 else 0))
                p.font.bold = r == 0
                p.font.color.rgb = TEAL if r == 0 else WHITE
    return table


# 1 — Cover
s = prs.slides.add_slide(blank)
s.background.fill.solid(); s.background.fill.fore_color.rgb = NAVY
rect(s, 0.75, 0.8, 0.15, 5.85, TEAL, radius=False)
textbox(s, 1.25, 1.12, 10.9, 0.35, "PROCESSUS DÉCISIONNEL BIG DATA", 13, TEAL, True)
textbox(s, 1.2, 1.8, 10.8, 1.25, "SOC-STREAM", 46, WHITE, True)
textbox(s, 1.25, 3.1, 10.6, 0.9,
        "Pipeline Big Data pour l’analyse de données réseau\net l’étude de la détection d’intrusions", 24, MUTED)
rect(s, 1.25, 4.42, 6.7, 0.58, PANEL)
textbox(s, 1.48, 4.55, 6.2, 0.28, "NiFi  →  Kafka  →  Spark  →  Iceberg  →  qualité & décision", 15, WHITE, True)
textbox(s, 1.25, 6.18, 9.0, 0.35, "Équipe et encadrant : à compléter avant la soutenance", 13, MUTED)
textbox(s, 11.1, 6.95, 1.0, 0.25, "10 décembre 2026", 9, MUTED, align=PP_ALIGN.RIGHT)
s.notes_slide.notes_text_frame.text = (
    "Durée indicative : 30 secondes.\n\n"
    "Bonjour. Nous présentons SOC-STREAM, un prototype de chaîne Big Data appliqué à l’analyse de données réseau. "
    "La présentation suit le cahier des charges et distingue les composants implémentés des résultats réellement vérifiés. "
    "Les noms de l’équipe et de l’encadrant doivent être ajoutés par le groupe."
)

# 2 — Problem
s = base("Pourquoi analyser les événements réseau ?", "Contexte", "Source : cahier des charges, §§ 1–3 ; scripts CIC-IDS2017 du dépôt.",
         "Le besoin est de transformer des événements réseau en informations exploitables : recevoir les événements, préserver leur provenance, les nettoyer, les agréger puis les restituer. CIC-IDS2017 fournit des exemples étiquetés de trafic bénin et d’attaques. Le prototype rejoue un jeu de données préparé ; il ne reçoit pas une capture réelle du réseau d’une organisation.", "50 s")
card(s, 0.95, 1.8, 3.65, 2.0, "Ingestion", "Faire transiter un flux d’événements depuis NiFi vers Kafka.", BLUE)
card(s, 4.85, 1.8, 3.65, 2.0, "Traitement", "Fiabiliser, enrichir et agréger les événements dans un Lakehouse.", TEAL)
card(s, 8.75, 1.8, 3.65, 2.0, "Décision", "Rendre les volumes, catégories et résultats ML compréhensibles.", AMBER)
arrow(s, 4.58, 2.55)
arrow(s, 8.48, 2.55)
rect(s, 0.95, 4.25, 11.45, 1.25, PANEL)
textbox(s, 1.25, 4.52, 10.8, 0.72,
        "Question du projet : comment construire une chaîne reproductible qui transforme les événements réseau en indicateurs de qualité et d’analyse ?", 21, WHITE, True)
textbox(s, 1.0, 5.92, 11.3, 0.55, "Périmètre démontré : données CIC-IDS2017 préparées, traitement borné et classification hors ligne.", 15, MUTED)

# 3 — Requirements
s = base("Ce que demande le cahier des charges", "Objectifs", "Source : CDC projet Processus Décisionnel Big Data.docx, §§ 1, 3 et 4.",
         "Le cahier demande une plateforme décisionnelle de bout en bout. Il impose un flux ou CDC, un Lakehouse Delta ou Iceberg, Great Expectations, une couche analytique, Spark MLlib avec feature engineering, Airflow et MLflow, des dashboards et un monitoring, ainsi que gouvernance et RGPD. Les livrables incluent un support de 10 à 15 diapositives et une démonstration en direct. Cette présentation reprend ces exigences et signale lesquelles restent partielles.", "55 s")
rows = [
    ("Ingestion", "NiFi + Kafka", "Flux événementiel"),
    ("Lakehouse / qualité", "Iceberg + MinIO + GE", "Bronze / Silver / Gold"),
    ("Analytics / ML", "Spark SQL + MLlib", "Agrégats et modèle"),
    ("MLOps / restitution", "Airflow + MLflow + dashboards", "Orchestration et suivi"),
    ("Gouvernance", "Catalogue, sécurité, RGPD", "À compléter / prouver"),
]
add_table(s, 1.0, 1.78, 11.35, 3.75, ["Volet du CDC", "Réponse du projet", "Preuve attendue"], rows, [3.0, 4.2, 4.15], 15)
textbox(s, 1.05, 5.82, 11.2, 0.6, "Le statut est évalué par preuve d’exécution, pas seulement par présence de code.", 17, AMBER, True)

# 4 — Architecture
s = base("Architecture retenue : orientation Kappa", "Architecture", "Sources : docker-compose.yml ; orchestration/dags/soc_stream_pipeline.py ; streaming/stream_processor.py.",
         "Le projet retient une orientation Kappa : un journal Kafka alimente le traitement et peut servir de source de rejeu. Le chemin validé pour la démonstration est néanmoins borné par Spark AvailableNow, il s’arrête après les messages disponibles et s’appuie sur un checkpoint. La partie apprentissage est hors ligne. Je décris donc une orientation Kappa du pipeline d’événements, et non un service temps réel de production déjà démontré.", "65 s")
nodes = [
    (0.95, "CIC-IDS2017\nJSONL préparé", BLUE),
    (3.35, "NiFi\ningestion", TEAL),
    (5.75, "Kafka\nnifi-network-events", BLUE),
    (8.15, "Spark Structured\nStreaming borné", AMBER),
    (10.55, "MinIO + Iceberg\nBronze / Silver / Gold", GREEN),
]
for x, label, color in nodes:
    rect(s, x, 2.2, 1.85, 1.12, PANEL_2)
    rect(s, x, 2.2, 1.85, 0.08, color, radius=False)
    textbox(s, x + 0.08, 2.48, 1.69, 0.62, label, 14, WHITE, True, align=PP_ALIGN.CENTER, valign=MSO_ANCHOR.MIDDLE)
for x in [2.82, 5.22, 7.62, 10.02]:
    textbox(s, x, 2.56, 0.42, 0.34, "→", 22, TEAL, True, align=PP_ALIGN.CENTER)
card(s, 1.05, 4.05, 3.35, 1.45, "Orchestration", "Airflow : NiFi → Spark → validations → export Gold.", AMBER, 14)
card(s, 4.98, 4.05, 3.35, 1.45, "Qualité", "Great Expectations : rapports Bronze, Silver, Gold, Quarantine.", BLUE, 14)
card(s, 8.9, 4.05, 3.35, 1.45, "Consommation", "Streamlit, Grafana et Prometheus ; ML/MLflow hors pipeline live.", GREEN, 14)
textbox(s, 1.1, 5.85, 11.0, 0.42, "Traitement borné ≠ détection continue sur le réseau d’une organisation.", 16, AMBER, True)

# 5 — Ingestion
s = base("Ingestion : NiFi alimente le topic Kafka", "De la source au journal", "Sources : orchestration/dags/soc_stream_pipeline.py ; ingestion/nifi/ ; topic Kafka nifi-network-events.",
         "L’ingestion utilise un jeu CIC-IDS2017 préparé en JSONL. Le DAG vérifie ces fichiers, contrôle l’état des processeurs NiFi et la présence de messages conservés dans le topic nifi-network-events. Les journaux précédents montrent que cette tâche d’ingestion a déjà réussi. Cela vérifie le chemin de démonstration, mais pas une collecte indépendante sur le réseau réel ni un débit soutenu en production.", "55 s")
card(s, 0.95, 1.85, 3.5, 2.0, "1 · Fichiers préparés", "Événements structurés issus de CIC-IDS2017.", BLUE)
card(s, 4.9, 1.85, 3.5, 2.0, "2 · Flux NiFi", "Processeurs provisionnés ; le DAG s’assure qu’ils sont RUNNING.", TEAL)
card(s, 8.85, 1.85, 3.5, 2.0, "3 · Kafka", "Topic nifi-network-events ; offsets et rétention servent au rejeu.", AMBER)
arrow(s, 4.52, 2.55)
arrow(s, 8.47, 2.55)
rect(s, 0.95, 4.3, 11.4, 1.0, PANEL)
textbox(s, 1.25, 4.55, 10.8, 0.45, "Preuve disponible : tâche ensure_nifi_ingestion réussie dans des runs antérieurs ; run courant à confirmer.", 17, WHITE, True)
textbox(s, 1.0, 5.7, 11.2, 0.65, "À démontrer pour le CDC : volume soutenu, latence de bout en bout et traitement d’événements nouveaux sans rejeu incontrôlé.", 15, MUTED)

# 6 — Lakehouse
s = base("Spark construit les couches du Lakehouse", "Traitement et stockage", "Source : streaming/stream_processor.py ; MinIO ; tables soc_catalog.soc_stream.*.",
         "Spark Structured Streaming lit le topic Kafka, parse et classe les événements, conserve les coordonnées Kafka et dirige les enregistrements invalides vers Quarantine. Bronze conserve les données reçues, Silver porte les événements nettoyés et enrichis, et Gold agrège par fenêtre temporelle et label. Les tables Iceberg sont stockées dans MinIO. Dans le DAG, Spark utilise --once : AvailableNow traite les éléments disponibles, puis termine. Le checkpoint borne la reprise ; le run courant doit encore confirmer la chaîne complète après réparation.", "60 s")
for x, title, body, color in [
    (1.0, "Bronze", "Brut + coordonnées topic / partition / offset", BLUE),
    (4.95, "Silver", "Événements nettoyés, typés, enrichis", TEAL),
    (8.9, "Gold", "Agrégats métier par fenêtre et catégorie", AMBER),
]:
    card(s, x, 2.05, 3.4, 1.75, title, body, color, 15)
textbox(s, 4.53, 2.62, 0.35, 0.35, "→", 22, TEAL, True, align=PP_ALIGN.CENTER)
textbox(s, 8.48, 2.62, 0.35, 0.35, "→", 22, TEAL, True, align=PP_ALIGN.CENTER)
rect(s, 1.0, 4.35, 10.8, 0.82, PANEL_2)
textbox(s, 1.25, 4.58, 10.3, 0.34, "Quarantine : événements rejetés avec leur raison ; MinIO stocke les tables Iceberg.", 16, WHITE, True)
textbox(s, 1.05, 5.62, 11.0, 0.7, "Mode de démonstration : traitement borné avec checkpoint ; aucun claim de streaming continu en production.", 16, AMBER, True)

# 7 — Data quality and repair
s = base("Qualité : anomalie Bronze identifiée puis corrigée", "Great Expectations", "Sources : data_quality/reports/*.csv ; bronze_dedup_repair.json (10-12-2026).",
         "Le contrôle d’unicité Bronze a détecté des répétitions des coordonnées Kafka parce que plusieurs checkpoints avaient relu les mêmes offsets avec une écriture append. Le diagnostic a trouvé 54 044 lignes, 27 222 clés distinctes, 26 822 doublons supplémentaires et zéro clé avec contenu contradictoire. La réparation a écrit un nouveau snapshot avec 27 222 lignes uniques et zéro doublon ; l’ancien snapshot Iceberg n’a pas été expiré. Le rapport GE post-réparation dans le DAG est en cours, donc je ne dis pas encore que le validateur Bronze a repassé.", "65 s")
card(s, 0.95, 1.85, 3.5, 2.0, "Avant", "54 044 lignes\n26 822 répétitions\n0 conflit de contenu", RED, 17)
card(s, 4.9, 1.85, 3.5, 2.0, "Réparation", "Déduplication sur topic / partition / offset ; nouveau snapshot Iceberg.", AMBER, 16)
card(s, 8.85, 1.85, 3.5, 2.0, "Après", "27 222 lignes\n0 doublon\nAncien snapshot conservé", GREEN, 17)
arrow(s, 4.56, 2.55)
arrow(s, 8.51, 2.55)
textbox(s, 1.05, 4.35, 11.1, 0.55, "Silver : 190/190 contrôles antérieurs réussis · Gold : 20/20 · Quarantine : 17/17.", 17, WHITE, True)
textbox(s, 1.05, 5.08, 11.1, 0.8, "Ces rapports sont datés d’avant la dernière exécution complète ; le DAG doit les régénérer après la réparation.", 15, AMBER)

# 8 — Business dashboard
s = base("Restitution métier : la vue Streamlit est alimentée", "Analytics et dashboard", "Sources : dashboard/pages/overview.py ; dashboard/data/gold_summary.csv exporté de Gold Iceberg.",
         "L’export Gold existant alimente maintenant la page Overview. La vue affiche 26 720 événements agrégés, dont 10 720 attaques et 16 000 événements bénins, soit 40,1 pour cent sur cet échantillon. Deux graphiques présentent les tendances et les catégories. Ces chiffres décrivent la fenêtre et les données de démonstration issues de CIC-IDS2017 ; ils ne sont pas une mesure du trafic réseau réel. Le conteneur est healthy et la page a été exécutée sans exception AppTest.", "55 s")
metrics = [("Événements", "26 720", TEAL), ("Attaques", "10 720", RED), ("Bénin", "16 000", BLUE), ("Part attaque", "40,1 %", AMBER)]
for i, (label, value, color) in enumerate(metrics):
    x = 0.95 + i * 2.92
    rect(s, x, 1.95, 2.6, 1.1, PANEL)
    textbox(s, x + 0.15, 2.12, 2.3, 0.25, label, 12, MUTED)
    textbox(s, x + 0.15, 2.46, 2.3, 0.42, value, 24, color, True)
card(s, 0.95, 3.55, 5.35, 1.7, "Évolution temporelle", "Série par fenêtre Gold ; comparaison des comptes attack / benign.", BLUE)
card(s, 6.75, 3.55, 5.35, 1.7, "Catégories", "Agrégats par label ; tableau des dernières fenêtres et filtre de catégorie.", TEAL)
textbox(s, 1.0, 5.75, 11.1, 0.65, "Démo Streamlit : http://localhost:8501 · indicateurs mis à jour depuis le CSV exporté par Airflow.", 15, MUTED)

# 9 — ML
s = base("Machine Learning : classification hors ligne avec Spark MLlib", "Modèles et MLOps", "Sources : ml/src/train.py ; ml/outputs/experiments_comparison.json ; MLflow local SQLite.",
         "La partie ML entraîne trois configurations Random Forest Spark MLlib sur CIC-IDS2017. Le pipeline impute les valeurs manquantes, assemble 77 variables et compare une baseline, un modèle réglé et un modèle pondéré. Les splits contiennent 20 714 lignes d’entraînement et 5 012 lignes de test ; le meilleur F1 attaque documenté est 0,9924 pour le run pondéré, avec recall 0,9958. Il s’agit d’une évaluation hors ligne. Le scoring d’exemples existe, mais le DAG n’entraîne pas le modèle et le modèle n’est pas branché au flux Kafka live. MLflow suit localement les expériences ; aucun service MLflow n’est défini dans Compose.", "70 s")
ml = max(ML_RUNS, key=lambda run: run["metrics"]["f1_attack"])
m = ml["metrics"]
for i, (label, value, color) in enumerate([
    ("Modèles", "3 Random Forest", TEAL),
    ("Variables", str(ml["params"]["n_features"]), BLUE),
    ("F1 attaque", f"{m['f1_attack']:.4f}", GREEN),
    ("Recall attaque", f"{m['recall_attack']:.4f}", AMBER),
]):
    x = 0.95 + i * 2.92
    rect(s, x, 1.8, 2.6, 0.95, PANEL)
    textbox(s, x + 0.12, 1.94, 2.35, 0.2, label, 11, MUTED)
    textbox(s, x + 0.12, 2.23, 2.35, 0.34, value, 19, color, True)
image = ROOT / "ml" / "outputs" / "confusion_matrix_rf_weighted.png"
ml_steps = ["Imputation", "77 variables", "Random Forest", "Métriques + MLflow"]
for i, label in enumerate(ml_steps):
    x = 0.95 + i * 2.92
    rect(s, x, 2.83, 2.45, 0.46, PANEL_2)
    textbox(s, x + 0.06, 2.93, 2.33, 0.22, label, 11, WHITE, True, align=PP_ALIGN.CENTER)
    if i < len(ml_steps) - 1:
        arrow(s, x + 2.52, 2.88, size=17)
if image.exists():
    s.shapes.add_picture(str(image), Inches(1.0), Inches(3.48), width=Inches(4.25), height=Inches(2.1))
card(s, 5.65, 3.55, 6.45, 1.85, "Interprétation", "5 012 lignes de test · matrice de confusion enregistrée.\nMLflow conserve paramètres, métriques et artefacts.\nClassification hors ligne ≠ détection live.", BLUE, 15)
textbox(s, 1.05, 6.0, 10.8, 0.45, "Pas de service MLflow dans Docker Compose ; interface lancée localement selon ml/README.md.", 14, MUTED)

# 10 — Airflow
s = base("Airflow orchestre le chemin ingestion → qualité → export", "Orchestration", "Source : orchestration/dags/soc_stream_pipeline.py ; exécutions Airflow du 10-12-2026.",
         "Le DAG soc_stream_pipeline séquence le contrôle des fichiers, l’ingestion NiFi/Kafka, Spark vers Iceberg, les validations Bronze, Silver, Gold et Quarantine, puis la publication du snapshot dashboard. Il orchestre donc le pipeline d’ingestion NiFi vers Kafka et Spark borné. Il n’inclut pas MLflow ni l’entraînement ML. Un ancien run a réussi avant l’incident des doublons ; le nouveau run déclenché après réparation est encore en cours au moment de la génération. Je ne le présente pas comme opérationnel de bout en bout avant sa fin en succès et la vérification du dernier export.", "65 s")
tasks = ["validate_inputs", "ensure_nifi_ingestion", "process_kafka_to_iceberg", "validate_bronze", "validate_silver", "validate_gold", "validate_quarantine", "publish_dashboard_snapshot"]
for i, task in enumerate(tasks):
    col = i if i < 4 else 7 - i
    row = i // 4
    x = 0.95 + col * 3.0
    y = 1.95 + row * 1.5
    rect(s, x, y, 2.65, 0.95, PANEL_2 if i not in (3,) else RGBColor(67, 43, 50))
    label = f"{i + 1}. {task.replace('_', chr(10), 1) if len(task) > 22 else task}"
    textbox(s, x + 0.12, y + 0.19, 2.4, 0.55, label, 12, WHITE, True, align=PP_ALIGN.CENTER, valign=MSO_ANCHOR.MIDDLE)
    if i < 3:
        arrow(s, x + 2.68, y + 0.28, "→", size=16)
    elif i > 4:
        arrow(s, x - 0.38, y + 0.28, "←", size=16)
arrow(s, 11.03, 2.98, "↓", size=17)
textbox(s, 1.0, 5.35, 11.1, 0.85, "Run manuel__bronze_repair_validation_20261210 : lancé et encore running au dernier relevé ; validation après réparation en attente.", 16, AMBER, True)

# 11 — Monitoring
s = base("Supervision technique : Prometheus et Grafana", "Observabilité", "Sources : monitoring/prometheus.yml ; monitoring/grafana/dashboards/*.json ; état Docker local.",
         "Prometheus collecte des métriques des exporters et Grafana provisionne des tableaux de bord plateforme et Kafka. Les interfaces sont exposées en local sur les ports 9090 et 3000. Les services et endpoints ont répondu dans les vérifications disponibles. Il faut toutefois distinguer ces vérifications de disponibilité de la validation de chaque panneau, alerte et seuil métier. Grafana supervise la plateforme ; Streamlit restitue les agrégats métier.", "50 s")
card(s, 1.0, 1.95, 3.35, 1.85, "Prometheus · :9090", "Collecte et consultation des séries de métriques.", BLUE)
card(s, 4.95, 1.95, 3.35, 1.85, "Exporters", "Kafka Exporter et probes de disponibilité configurés.", TEAL)
card(s, 8.9, 1.95, 3.35, 1.85, "Grafana · :3000", "Dashboards provisionnés : état plateforme et Kafka.", AMBER)
arrow(s, 4.52, 2.65)
arrow(s, 8.47, 2.65)
rect(s, 1.0, 4.25, 11.2, 0.95, PANEL)
textbox(s, 1.25, 4.51, 10.7, 0.42, "Validation connue : services accessibles et endpoints de santé répondants ; vérifier les panneaux à l’écran le jour de la démo.", 16, WHITE, True)
textbox(s, 1.05, 5.55, 11.0, 0.55, "Prometheus/Grafana mesurent l’infrastructure ; les indicateurs métier viennent de Gold dans Streamlit.", 15, MUTED)

# 12 — Demo route
s = base("Parcours de démonstration recommandé", "Démonstration", "Interfaces locales configurées : NiFi :8443 · Airflow :8080 · Grafana :3000 · Prometheus :9090 · Streamlit :8501.",
         "Pour la vidéo, commencer par l’architecture et le flux NiFi/Kafka, puis montrer le DAG et ses tâches avec le dernier état réel. Dans Streamlit, montrer les indicateurs Gold et l’onglet qualité, en signalant le statut courant du rapport Bronze. Terminer par Grafana et Prometheus : expliquer le périmètre des métriques. Ne pas lancer une commande de rejeu Spark en parallèle du DAG ; le checkpoint et les offsets doivent rester cohérents.", "55 s")
steps = [
    ("1", "NiFi", "Processeurs et flux actif"),
    ("2", "Kafka", "Topic nifi-network-events"),
    ("3", "Airflow", "DAG et état de chaque tâche"),
    ("4", "Streamlit", "Overview puis rapports GE"),
    ("5", "Grafana", "Dashboards et métriques Prometheus"),
]
for i, (num, title, body) in enumerate(steps):
    x = 0.75 + i * 2.53
    rect(s, x, 2.0, 2.22, 2.15, PANEL)
    rect(s, x + 0.18, 2.2, 0.48, 0.48, TEAL if i < 3 else BLUE)
    textbox(s, x + 0.18, 2.29, 0.48, 0.2, num, 14, NAVY, True, align=PP_ALIGN.CENTER)
    textbox(s, x + 0.2, 2.9, 1.84, 0.35, title, 17, WHITE, True)
    textbox(s, x + 0.2, 3.35, 1.84, 0.62, body, 13, MUTED)
    if i < len(steps) - 1:
        arrow(s, x + 2.25, 2.85, size=16)
textbox(s, 0.95, 4.72, 11.4, 0.75, "Précaution : un écran qui s’ouvre ne prouve pas à lui seul l’exécution complète du pipeline.", 18, AMBER, True)

# 13 — Current evidence
s = base("État vérifié à la préparation du support", "Résultats et limites", "Sources : Docker healthchecks ; rapports GE ; rapport repair Bronze ; tests AppTest Streamlit.",
         "Au dernier contrôle, le dashboard répond en HTTP 200, son healthcheck Docker est healthy, la page Overview rend deux graphiques et les deux pages Streamlit passent AppTest sans exception. L’export Gold existant donne 26 720 événements. La réparation Bronze est confirmée par son rapport avant/après. Le nouveau run Airflow est encore running au dernier état consulté ; ses validations et son export final sont donc en attente. La documentation affiche des composants qui ne sont pas tous présents dans Compose, notamment PostgreSQL et un serveur MLflow.", "60 s")
card(s, 0.95, 1.85, 3.55, 1.65, "Confirmé", "Streamlit healthy · Gold exporté · Bronze dédupliqué.", GREEN)
card(s, 4.88, 1.85, 3.55, 1.65, "En cours", "Run Airflow post-réparation ; résultat final non confirmé.", AMBER)
card(s, 8.82, 1.85, 3.55, 1.65, "Non démontré", "Détection réseau live, MLOps de bout en bout, gouvernance/RGPD.", RED)
textbox(s, 1.0, 4.08, 11.2, 1.3, "Conclusion de statut : des composants importants fonctionnent et des résultats sont visibles, mais la chaîne complète ne sera déclarée validée qu’après un run Airflow réussi jusqu’à publish_dashboard_snapshot.", 20, WHITE, True)

# 14 — Traceability matrix
s = base("Traçabilité : exigences du cahier des charges", "Conformité au CDC", "Statuts basés sur le code et les preuves consultées le 10-12-2026 ; à actualiser après fin du DAG.",
         "Cette matrice relie chaque volet du cahier des charges à une preuve et à un statut. L’ingestion est partiellement validée par les tâches NiFi/Kafka antérieures. Iceberg, les couches et Great Expectations sont implémentés, mais le run après réparation est en cours. L’analytics Gold et le dashboard sont visibles sur l’export actuel. Spark MLlib et les expériences MLflow existent hors du DAG. L’orchestration de la chaîne data est là, mais le MLOps de bout en bout ne l’est pas. La gouvernance, la sécurité formelle et le volet RGPD sont à documenter et démontrer.", "75 s")
rows = [
    ("Ingestion flux", "NiFi → Kafka, topic nifi-network-events", "Partiel"),
    ("Lakehouse + GE", "Iceberg/MinIO, 4 couches ; réparation Bronze faite", "Partiel · DAG en cours"),
    ("Analytics", "Agrégats Gold par fenêtre/label + Streamlit", "Implémenté · export visible"),
    ("Spark MLlib", "3 Random Forest ; 77 features ; test 5 012 lignes", "Validé hors ligne"),
    ("MLOps Airflow/MLflow", "DAG data ; MLflow local, non inclus au DAG", "Partiel"),
    ("Dashboard / monitoring", "Streamlit + Grafana + Prometheus", "Services validés ; panneaux à démontrer"),
    ("Catalogue / sécurité / RGPD", "Pas de dispositif complet prouvé dans les sources", "À réaliser / documenter"),
]
add_table(s, 0.82, 1.76, 11.75, 4.55, ["Exigence", "Réponse / preuve", "Statut"], rows, [2.45, 6.6, 2.7], 12)

# 15 — Conclusion and references
s = base("Conclusion : un prototype intégrable, avec validations restantes", "Conclusion", "Références : cahier des charges fourni ; README.md ; docs/architecture.md ; scripts et rapports cités en notes.",
         "SOC-STREAM relie une ingestion NiFi/Kafka, un traitement Spark borné, un stockage Iceberg et MinIO, des contrôles qualité, un modèle ML hors ligne et des interfaces. La déduplication Bronze corrige l’anomalie diagnostiquée sans supprimer l’ancien snapshot, et Streamlit affiche maintenant les agrégats Gold. La prochaine preuve déterminante est le succès du DAG complet après réparation ; les chantiers de gouvernance/RGPD et d’intégration MLlive restent ouverts. La démo doit rester fidèle aux limites du dataset et à l’absence d’une sonde réseau de production.", "55 s")
card(s, 0.95, 1.8, 5.45, 2.15, "Prochaine priorité", "Confirmer le run Airflow jusqu’à publish_dashboard_snapshot, puis actualiser les rapports et le CSV Gold.", TEAL, 16)
card(s, 6.85, 1.8, 5.45, 2.15, "À compléter", "Gouvernance/catalogue et RGPD ; intégrer le ML au workflow si requis ; documenter rôles et rapport technique.", AMBER, 16)
textbox(s, 1.0, 4.45, 11.2, 0.5, "Dataset CIC-IDS2017 : https://www.unb.ca/cic/datasets/ids-2017.html", 13, MUTED)
textbox(s, 1.0, 5.08, 11.1, 0.8, "Merci — questions", 30, WHITE, True)


OUTPUT.parent.mkdir(parents=True, exist_ok=True)
prs.save(OUTPUT)
print(f"Created {OUTPUT} ({len(prs.slides)} slides)")
