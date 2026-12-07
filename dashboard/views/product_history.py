import re

import altair as alt
import pandas as pd
import streamlit as st

from dashboard.data import query

st.title("Product History")
st.caption(
    "Source: marts.dim_products_history (SCD type 2, one row per product version) and "
    "marts.fct_sales, which points every sale at the version in effect on its date."
)

versions = query("""select product_id, version_number, product_name, category, brand,
                           list_price, unit_cost, effective_from, valid_from, valid_to, is_current
                    from marts.dim_products_history order by product_id, version_number""")
if versions.empty:
    st.info("No product history yet. Run the pipeline first.")
    st.stop()

changed_ids = versions.loc[versions["version_number"] > 1, "product_id"].unique()
c1, c2, c3 = st.columns(3)
c1.metric("Products", versions["product_id"].nunique())
c2.metric("Product versions", len(versions))
c3.metric("Products changed at least once", len(changed_ids))

st.subheader("What changed")
if len(changed_ids) == 0:
    st.write("No product has more than one version yet.")
    st.stop()

prev = versions.copy()
prev["version_number"] += 1
changes = versions[versions["version_number"] > 1].merge(
    prev[["product_id", "version_number", "category", "list_price", "unit_cost"]],
    on=["product_id", "version_number"],
    suffixes=("", "_before"),
)
changes["price_change_pct"] = (
    100 * (changes["list_price"] - changes["list_price_before"]) / changes["list_price_before"]
).round(1)
changes["recategorised"] = changes["category"] != changes["category_before"]
st.dataframe(
    changes[
        [
            "product_id",
            "product_name",
            "effective_from",
            "category_before",
            "category",
            "list_price_before",
            "list_price",
            "price_change_pct",
            "unit_cost_before",
            "unit_cost",
        ]
    ],
    hide_index=True,
    width="stretch",
)

st.subheader("One product over time")
product = st.selectbox("Product", sorted(changed_ids))
if not re.fullmatch(r"[A-Za-z0-9_-]+", product):  # ids come from the table; keep SQL safe
    st.stop()
monthly = query(f"""
    select date_trunc('month', f.date_day) as month, h.version_number,
           sum(f.quantity) as units, round(sum(f.net_revenue) / sum(f.quantity), 2) as avg_price,
           round(sum(f.cost_amount) / sum(f.quantity), 2) as avg_unit_cost
    from marts.fct_sales f
    join marts.dim_products_history h on h.product_version_key = f.product_version_key
    where f.product_id = '{product}'
    group by 1, 2 order by 1""")
st.dataframe(versions[versions["product_id"] == product], hide_index=True, width="stretch")
if not monthly.empty:
    monthly["month"] = pd.to_datetime(monthly["month"])
    monthly["version"] = "v" + monthly["version_number"].astype(str)
    st.altair_chart(
        alt.Chart(monthly)
        .mark_bar()
        .encode(
            x=alt.X("yearmonth(month):T", title=None),
            y=alt.Y("avg_unit_cost:Q", title="unit cost booked on sales"),
            color=alt.Color("version:N", title="product version"),
            tooltip=["month", "version", "units", "avg_price", "avg_unit_cost"],
        )
        .properties(height=240),
        width="stretch",
    )
    st.caption(
        "Sales before the change are costed with the old version and sales after it with the "
        "new one; history is not restated when the product master changes."
    )
