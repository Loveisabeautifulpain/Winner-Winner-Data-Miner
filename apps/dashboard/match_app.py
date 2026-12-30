"""Tournament and simulated live areas (TASK-012).

Run from the root of the repo with WWDM_PG_DSN set to a login that has wwdm_reader:

    python -m streamlit run apps/dashboard/match_app.py
"""

import streamlit as st

from apps.dashboard.match_pages import render_live, render_tournament

AREAS = {"Giải đấu": render_tournament, "Trận mô phỏng": render_live}

st.set_page_config(page_title="WWDM · Giải đấu và trận mô phỏng", layout="wide")
AREAS[st.sidebar.radio("Khu vực", list(AREAS), key="match_area")]()
