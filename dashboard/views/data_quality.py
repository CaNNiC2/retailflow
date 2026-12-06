import altair as alt
import pandas as pd
import streamlit as st

from dashboard.data import query

st.title("Data Quality")
st.caption(
    "Source: marts.mart_data_quality_summary, intermediate.quarantine_sales and "
    "ops.dbt_run_results (results of the latest dbt build)."
)

dq = query("select check_group, measure, record_count from marts.mart_data_quality_summary")
if dq.empty:
    st.info("No data quality summary yet. Run the pipeline first.")
    st.stop()
m = dict(zip(dq["measure"], pd.to_numeric(dq["record_count"]), strict=False))

c1, c2, c3, c4 = st.columns(4)
c1.metric("Raw rows received", f"{m.get('raw_rows', 0):,.0f}")
c2.metric("Duplicates removed", f"{m.get('duplicate_rows_removed', 0):,.0f}")
c3.metric("Quarantined", f"{m.get('quarantined_rows', 0):,.0f}")
c4.metric("Valid rows in fct_sales", f"{m.get('valid_rows_in_fct', 0):,.0f}")
balanced = m.get("raw_rows") == (
    m.get("duplicate_rows_removed", 0)
    + m.get("quarantined_rows", 0)
    + m.get("valid_rows_in_fct", 0)
)
(st.success if balanced else st.error)(
    "Every raw row is accounted for (duplicates + quarantined + valid = raw)."
    if balanced
    else "Raw rows do not reconcile with duplicates + quarantined + valid rows."
)

left, right = st.columns(2)
with left:
    st.subheader("Quarantined records by reason")
    reasons = dq[
        dq["measure"].str.startswith("quarantined_") & (dq["measure"] != "quarantined_rows")
    ].copy()
    reasons["reason"] = reasons["measure"].str.removeprefix("quarantined_")
    if reasons.empty:
        st.write("No quarantined records.")
    else:
        st.altair_chart(
            alt.Chart(reasons)
            .mark_bar(color="#cf222e")
            .encode(
                x=alt.X("record_count:Q", title="records"),
                y=alt.Y("reason:N", sort="-x", title=None),
                tooltip=["reason", "record_count"],
            )
            .properties(height=200),
            width="stretch",
        )
with right:
    st.subheader("Data quality tests (latest dbt build)")
    tests = query("""
        select node_name, resource_type, status, failures, message
        from ops.dbt_run_results
        where resource_type in ('test', 'unit_test')
          and invocation_id = (select invocation_id from ops.dbt_run_results
                               where resource_type = 'test'
                               order by generated_at desc limit 1)""")
    if tests.empty:
        st.write("No dbt test results recorded yet.")
    else:
        counts = tests["status"].value_counts()
        t1, t2, t3 = st.columns(3)
        t1.metric("Passed", int(counts.get("pass", 0)))
        t2.metric("Warnings", int(counts.get("warn", 0)))
        t3.metric("Failed / errors", int(counts.get("fail", 0) + counts.get("error", 0)))
        flagged = tests[tests["status"] != "pass"]
        if not flagged.empty:
            st.caption(
                "Warnings are detection-only checks on RAW data (e.g. duplicates the "
                "pipeline removes later). Failures would block the build."
            )
            st.dataframe(
                flagged[["node_name", "status", "failures"]],
                hide_index=True,
                width="stretch",
            )

st.subheader("Quarantine sample")
sample = query("""select transaction_id, dq_issue, transaction_ts_raw, product_id, quantity_raw,
                         unit_price_raw, _source_file, _source_row
                  from intermediate.quarantine_sales order by _source_file, _source_row
                  limit 200""")
st.dataframe(sample, hide_index=True, width="stretch")

with st.expander("All dbt test results"):
    st.dataframe(tests, hide_index=True, width="stretch")
