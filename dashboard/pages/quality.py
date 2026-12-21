from __future__ import annotations

from datetime import datetime

import pandas as pd
import streamlit as st

from data_access import REPORTS_DIR, read_validation_report


st.title("Qualité des données · Great Expectations", anchor=False)
st.caption(
    "Vue de consultation des rapports CSV produits par les validations Great Expectations "
    "du DAG Airflow. Les rapports restent les preuves de validation du pipeline."
)

layers = {
    "Bronze": "bronze_validation_report.csv",
    "Silver": "silver_validation_report.csv",
    "Gold": "gold_validation_report.csv",
    "Quarantine": "quarantine_validation_report.csv",
}
report_errors = {}
reports = {}
for layer, filename in layers.items():
    report_path = REPORTS_DIR / filename
    try:
        report_mtime = report_path.stat().st_mtime if report_path.is_file() else 0.0
    except OSError:
        report_mtime = 0.0
    reports[layer], report_errors[layer] = read_validation_report(
        str(report_path), report_mtime
    )

columns = st.columns(4)
for column, (layer, report) in zip(columns, reports.items()):
    with column.container(border=True):
        if report.empty:
            st.metric(layer, "Indisponible" if not report_errors[layer] else "Illisible")
            st.caption(report_errors[layer] or "Aucun rapport présent")
        else:
            passed = int(report["success"].sum())
            failed = int((~report["success"]).sum())
            st.metric(layer, f"{passed}/{len(report)} réussis")
            st.caption(f"Échecs : {failed} · Mis à jour {datetime.fromtimestamp((REPORTS_DIR / layers[layer]).stat().st_mtime).strftime('%d/%m/%Y %H:%M')}")

layer_name = st.selectbox("Couche à examiner", list(layers))
report = reports[layer_name]
if report.empty:
    st.info(
        report_errors[layer_name] or f"Le rapport de validation {layer_name} n’est pas encore présent."
    )
else:
    failures = report.loc[~report["success"]]
    if failures.empty:
        st.success(f"Toutes les {len(report)} vérifications de {layer_name} ont réussi.")
    else:
        st.error(f"{len(failures)} vérification(s) de {layer_name} ont échoué.")
        st.dataframe(failures, hide_index=True, width="stretch", alt=f"Échecs de validation Great Expectations pour {layer_name}")
    with st.expander("Afficher toutes les vérifications"):
        st.dataframe(report, hide_index=True, width="stretch", alt=f"Toutes les vérifications Great Expectations pour {layer_name}")
    st.download_button(
        f"Télécharger le rapport {layer_name}",
        data=report.to_csv(index=False).encode("utf-8"),
        file_name=layers[layer_name],
        mime="text/csv",
        icon=":material/download:",
    )

st.info(
    "Great Expectations Core ne fournit pas une interface web interactive de gestion. "
    "Cette page présente ses résultats d’exécution ; elle ne remplace pas les Data Docs statiques natifs."
)
