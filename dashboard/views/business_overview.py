import altair as alt
import pandas as pd
import streamlit as st

from dashboard.data import query

st.title("Business Overview")
st.caption(
    "Source: dbt marts (mart_daily_revenue, mart_product_performance, "
    "mart_category_performance). All amounts in EUR, net of discounts."
)

daily = query("select * from marts.mart_daily_revenue")
if daily.empty:
    st.info("No sales in the marts yet. Run the pipeline first.")
    st.stop()
daily["date_day"] = pd.to_datetime(daily["date_day"])
for col in ["net_revenue", "gross_profit", "cost_amount", "transactions", "units_sold"]:
    daily[col] = pd.to_numeric(daily[col])

# ---- filters --------------------------------------------------------------
min_d, max_d = daily["date_day"].min().date(), daily["date_day"].max().date()
f1, f2 = st.columns([2, 3])
date_range = f1.date_input("Date range", (min_d, max_d), min_value=min_d, max_value=max_d)
stores = sorted(daily["store_name"].unique())
picked = f2.multiselect("Stores", stores, placeholder="All stores")
if isinstance(date_range, tuple) and len(date_range) == 2:
    start, end = (pd.Timestamp(d) for d in date_range)
else:
    start, end = pd.Timestamp(min_d), pd.Timestamp(max_d)
view = daily[(daily["date_day"] >= start) & (daily["date_day"] <= end)]
if picked:
    view = view[view["store_name"].isin(picked)]

# ---- KPIs (sums of additive mart measures) --------------------------------
revenue, profit = view["net_revenue"].sum(), view["gross_profit"].sum()
transactions = int(view["transactions"].sum())
k1, k2, k3, k4 = st.columns(4)
k1.metric("Net revenue", f"€{revenue:,.0f}")
k2.metric(
    "Gross profit",
    f"€{profit:,.0f}",
    f"{profit / revenue:.1%} margin" if revenue else None,
    delta_color="off",
)
k3.metric("Transactions", f"{transactions:,}")
k4.metric("Avg transaction value", f"€{revenue / transactions:,.2f}" if transactions else "–")

# ---- monthly trend --------------------------------------------------------
monthly = (
    view.assign(month=view["date_day"].dt.to_period("M").dt.to_timestamp())
    .groupby("month", as_index=False)[["net_revenue", "gross_profit"]]
    .sum()
    .melt("month", var_name="measure", value_name="eur")
)
st.subheader("Monthly sales trend")
st.altair_chart(
    alt.Chart(monthly)
    .mark_line(point=True)
    .encode(
        x=alt.X("month:T", title=None, axis=alt.Axis(format="%b %Y")),
        y=alt.Y("eur:Q", title="EUR"),
        color=alt.Color("measure:N", title=None, scale=alt.Scale(range=["#1f6feb", "#2da44e"])),
        tooltip=["month:T", "measure:N", alt.Tooltip("eur:Q", format=",.0f")],
    )
    .properties(height=300),
    width="stretch",
)

# ---- store and product performance ---------------------------------------
left, right = st.columns(2)
with left:
    st.subheader("Revenue by store")
    by_store = (
        view.groupby("store_name", as_index=False)["net_revenue"]
        .sum()
        .sort_values("net_revenue", ascending=False)
    )
    st.altair_chart(
        alt.Chart(by_store)
        .mark_bar(color="#1f6feb")
        .encode(
            x=alt.X("net_revenue:Q", title="EUR"),
            y=alt.Y("store_name:N", sort="-x", title=None),
            tooltip=["store_name", alt.Tooltip("net_revenue:Q", format=",.0f")],
        )
        .properties(height=max(250, 18 * len(by_store))),
        width="stretch",
    )
with right:
    st.subheader("Top 10 products")
    st.caption("All dates and stores")
    products = query("""select product_name, category, units_sold, net_revenue, gross_margin_pct
                        from marts.mart_product_performance order by revenue_rank limit 10""")
    st.dataframe(
        products,
        hide_index=True,
        width="stretch",
        column_config={
            "net_revenue": st.column_config.NumberColumn("Net revenue", format="€%.0f"),
            "gross_margin_pct": st.column_config.NumberColumn("Margin", format="%.3f"),
        },
    )

st.subheader("Category performance")
st.caption("All dates and stores")
categories = query("""select category, transactions, units_sold, net_revenue, gross_profit,
                             gross_margin_pct, revenue_share_pct
                      from marts.mart_category_performance order by net_revenue desc""")
st.dataframe(
    categories,
    hide_index=True,
    width="stretch",
    column_config={
        "net_revenue": st.column_config.NumberColumn("Net revenue", format="€%.0f"),
        "gross_profit": st.column_config.NumberColumn("Gross profit", format="€%.0f"),
        "gross_margin_pct": st.column_config.NumberColumn("Margin", format="%.3f"),
        "revenue_share_pct": st.column_config.NumberColumn("Share", format="%.3f"),
    },
)
