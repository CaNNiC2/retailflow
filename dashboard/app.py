"""RetailFlow dashboard. Run with: streamlit run dashboard/app.py"""

import sys
from pathlib import Path

import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from dashboard.data import mode_banner  # noqa: E402

st.set_page_config(page_title="RetailFlow", page_icon="🛒", layout="wide")

pages = st.navigation(
    [
        st.Page("views/business_overview.py", title="Business Overview", default=True),
        st.Page("views/data_quality.py", title="Data Quality"),
        st.Page("views/pipeline_operations.py", title="Pipeline Operations"),
        st.Page("views/product_history.py", title="Product History"),
        st.Page("views/lineage.py", title="Lineage"),
    ]
)
st.sidebar.markdown("### RetailFlow")
mode_banner()
pages.run()
