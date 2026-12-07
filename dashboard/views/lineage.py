import os
from pathlib import Path

import streamlit as st

from dashboard.lineage import build_lineage, load_manifest, to_dot
from retailflow.config import PROJECT_ROOT

st.title("Lineage")
# DBT_TARGET_PATH is dbt's own setting for where it writes target/; the pipeline honours it.
MANIFEST = (
    Path(os.environ.get("DBT_TARGET_PATH", PROJECT_ROOT / "dbt" / "target")) / "manifest.json"
)
st.caption(
    "Built from manifest.json, written by the last dbt run in this checkout. Sources, seeds, "
    "models and snapshots; tests are left out."
)

if not MANIFEST.exists():
    st.info("No dbt manifest yet. Run the pipeline (or dbt parse) first.")
    st.stop()

lineage = build_lineage(load_manifest(MANIFEST))
names = {info["name"]: uid for uid, info in lineage.nodes.items()}
choice = st.selectbox(
    "Focus on one node (shows everything upstream and downstream of it)",
    ["(whole project)", *sorted(names)],
    index=sorted(names).index("fct_sales") + 1 if "fct_sales" in names else 0,
)
focus = None if choice == "(whole project)" else names[choice]
shown = lineage.subgraph(focus)

c1, c2, c3 = st.columns(3)
c1.metric("Nodes shown", len(shown.nodes))
c2.metric("Upstream", len(lineage.upstream(focus)) if focus else "-")
c3.metric("Downstream", len(lineage.downstream(focus)) if focus else "-")
st.graphviz_chart(to_dot(shown, focus), width="stretch")
st.caption(
    "Colours: sources and seeds grey, staging blue, intermediate yellow, marts green, "
    "snapshots purple."
)
