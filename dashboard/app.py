"""SOC-STREAM métier and data-quality dashboard."""

from pathlib import Path

import streamlit as st


st.set_page_config(
    page_title="SOC-STREAM | Sécurité réseau",
    page_icon=":material/security:",
    layout="wide",
)

overview = st.Page(
    str(Path(__file__).parent / "pages" / "overview.py"),
    title="Vue métier",
    icon=":material/monitoring:",
    default=True,
)
quality = st.Page(
    str(Path(__file__).parent / "pages" / "quality.py"),
    title="Qualité Great Expectations",
    icon=":material/fact_check:",
)
navigation = st.navigation([overview, quality], position="sidebar")
navigation.run()
