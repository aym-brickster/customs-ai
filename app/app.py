"""Customs AI Workbench - entry point with two pages (Databricks App, synthetic sample data)."""
import streamlit as st

st.set_page_config(page_title="Customs AI Workbench", page_icon=":material/inventory_2:", layout="wide")

import backend  # noqa: E402

with st.sidebar:
    st.markdown("### Customs AI Workbench")
    st.caption(f"Signed in as **{backend.user_email()}**")
    try:
        st.caption(backend.init_lakebase())
    except Exception as e:  # keep the chat usable even if the database is unreachable
        st.warning(f"Lakebase not reachable: {e}")
    st.caption("Synthetic sample data. Data access uses your own Databricks permissions.")

pg = st.navigation([
    st.Page("review_page.py", title="Classification review", icon=":material/fact_check:", default=True),
    st.Page("copilot_page.py", title="Audit Copilot", icon=":material/forum:"),
])
pg.run()
