from __future__ import annotations

from pathlib import Path

import pandas as pd
import streamlit as st

from data_access import GOLD_PATH, load_gold, read_ml_runs


st.title("SOC-STREAM", anchor=False)
st.caption("Surveillance du trafic réseau et des événements d’intrusion — données agrégées depuis Gold/Iceberg.")

try:
    source_mtime = GOLD_PATH.stat().st_mtime if GOLD_PATH.is_file() else 0.0
except OSError:
    source_mtime = 0.0
gold, gold_error = load_gold(str(GOLD_PATH), source_mtime)

if st.button("Actualiser les données", icon=":material/refresh:"):
    st.cache_data.clear()
    st.rerun()

if gold.empty:
    st.info(
        gold_error or "Aucune ligne Gold n’est disponible.",
        title="Données métier indisponibles",
    )
    st.caption(
        "Cette page se met à jour après publication de l’export Gold par le pipeline. "
        "L’interface est disponible, mais les indicateurs ne sont pas validés tant que cet export manque."
    )
else:
    st.caption(
        f"Export Gold : {GOLD_PATH.name} · dernière modification "
        f"{pd.Timestamp(source_mtime, unit='s', tz='UTC').strftime('%d/%m/%Y %H:%M UTC')}"
    )
    with st.container(horizontal=True, vertical_alignment="bottom"):
        labels = ["Toutes les catégories", *sorted(gold["Label"].dropna().astype(str).unique())]
        selected_label = st.selectbox("Catégorie d’événement", labels)

    filtered = gold.copy()
    if selected_label != "Toutes les catégories":
        filtered = filtered[filtered["Label"].astype(str) == selected_label]

    total_events = int(filtered["event_count"].sum())
    attack_events = int(filtered["attack_count"].sum())
    benign_events = int(filtered["benign_count"].sum())
    attack_rate = attack_events / total_events if total_events else 0.0

    with st.container(horizontal=True):
        st.metric("Événements traités", f"{total_events:,}", border=True)
        st.metric("Événements d’attaque", f"{attack_events:,}", border=True)
        st.metric("Trafic bénin", f"{benign_events:,}", border=True)
        st.metric("Part d’attaques", f"{attack_rate:.1%}", border=True)

    left, right = st.columns(2)
    with left.container(border=True):
        st.subheader("Évolution des attaques")
        trend = (
            filtered.groupby("window_start", as_index=False)[["attack_count", "benign_count"]]
            .sum()
            .sort_values("window_start")
        )
        trend["window_start"] = trend["window_start"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")
        st.echarts_chart(
            {
                "legend": {},
                "tooltip": {"trigger": "axis", "valueFormatter": "%,d"},
                "dataset": {"source": trend},
                "xAxis": {"type": "category", "axisLabel": {"hideOverlap": True}},
                "yAxis": {"type": "value"},
                "dataZoom": [{"type": "inside"}, {"type": "slider"}],
                "series": [
                    {"type": "line", "name": "Attaques", "smooth": True, "showSymbol": False,
                     "encode": {"x": "window_start", "y": "attack_count"}},
                    {"type": "line", "name": "Bénin", "smooth": True, "showSymbol": False,
                     "encode": {"x": "window_start", "y": "benign_count"}},
                ],
            },
            height=340,
            alt="Nombre d’attaques et de flux bénins par fenêtre temporelle",
        )

    with right.container(border=True):
        st.subheader("Répartition par catégorie")
        by_label = (
            filtered.groupby("Label", as_index=False)[["event_count", "attack_count"]]
            .sum()
            .sort_values("attack_count", ascending=False)
        )
        st.echarts_chart(
            {
                "tooltip": {"trigger": "axis", "valueFormatter": "%,d"},
                "dataset": {"source": by_label},
                "xAxis": {"type": "value"},
                "yAxis": {"type": "category", "inverse": True},
                "series": [{"type": "bar", "name": "Attaques", "encode": {"x": "attack_count", "y": "Label"}}],
            },
            height=340,
            alt="Nombre d’événements d’attaque par catégorie CIC-IDS2017",
        )

    with st.container(border=True):
        st.subheader("Dernières fenêtres Gold")
        recent = gold.sort_values("window_start", ascending=False).head(30).copy()
        recent["window_start"] = recent["window_start"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")
        recent["window_end"] = recent["window_end"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")
        st.dataframe(recent, hide_index=True, width="stretch", alt="Agrégats récents produits par Spark dans Gold")

    with st.expander("Résultats du modèle MLlib / MLflow"):
        runs = read_ml_runs()
        if not runs:
            st.info("Aucun résumé d’expérience MLflow trouvé.")
        else:
            model_rows = []
            for run in runs:
                metrics = run.get("metrics", {})
                model_rows.append(
                    {
                        "Expérience": run.get("run_name", "—"),
                        "F1 attaque": metrics.get("f1_attack"),
                        "Rappel attaque": metrics.get("recall_attack"),
                        "ROC-AUC": metrics.get("roc_auc"),
                        "Lignes test": metrics.get("total_test_samples"),
                    }
                )
            st.dataframe(pd.DataFrame(model_rows), hide_index=True, width="stretch", alt="Comparaison des expériences Spark MLlib suivies dans MLflow")
            st.caption("Ces scores viennent du jeu de test CIC-IDS2017 ; ils ne prouvent pas une détection d’attaque en direct.")

st.caption("Le flux est simulé à partir de CIC-IDS2017. Ces agrégats ne représentent pas une sonde réseau de production.")

