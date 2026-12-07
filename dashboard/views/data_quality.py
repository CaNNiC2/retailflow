import altair as alt
import pandas as pd
import streamlit as st

from dashboard.data import query

st.title("Data Quality")
st.caption(
    "Source: marts.mart_data_quality_summary, marts.mart_quarantine_corrections, "
    "intermediate.quarantine_sales, ops.ingestion_files and ops.dbt_run_results."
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

st.subheader("Trends")
trend_left, trend_right = st.columns(2)
with trend_left:
    st.caption("Invalid rows per delivered sales file (quarantined / rows in file)")
    per_file = query("""
        select f.file_name, min(f.updated_at) as loaded_at, max(f.rows_in_file) as rows_in_file,
               count(q.transaction_id) as quarantined
        from ops.ingestion_files f
        left join intermediate.quarantine_sales q on q._source_file = f.file_name
        where f.status = 'LOADED' and f.entity = 'sales'
        group by f.file_name order by loaded_at, f.file_name""")
    if per_file.empty:
        st.write("No sales files loaded yet.")
    else:
        per_file["invalid_pct"] = (
            100
            * per_file["quarantined"]
            / per_file["rows_in_file"].where(per_file["rows_in_file"] > 0)
        ).round(2)
        st.altair_chart(
            alt.Chart(per_file)
            .mark_bar(color="#bf8700")
            .encode(
                x=alt.X("file_name:N", sort=None, title=None),
                y=alt.Y("invalid_pct:Q", title="invalid %"),
                tooltip=["file_name", "rows_in_file", "quarantined", "invalid_pct"],
            )
            .properties(height=240),
            width="stretch",
        )
with trend_right:
    st.caption("dbt test outcomes per build (ops.dbt_run_results)")
    test_history = query("""
        select invocation_id, min(generated_at) as built_at,
               count_if(status = 'pass') as passed,
               count_if(status = 'warn') as warned,
               count_if(status in ('fail', 'error')) as failed
        from ops.dbt_run_results
        where resource_type in ('test', 'unit_test')
        group by invocation_id order by built_at""")
    if test_history.empty:
        st.write("No dbt builds recorded yet.")
    else:
        long = test_history.melt(
            id_vars=["invocation_id", "built_at"],
            value_vars=["passed", "warned", "failed"],
            var_name="outcome",
            value_name="tests",
        )
        long["built_at"] = pd.to_datetime(long["built_at"])
        st.altair_chart(
            alt.Chart(long)
            .mark_bar()
            .encode(
                x=alt.X("built_at:T", title="dbt build (UTC)"),
                y=alt.Y("tests:Q", title="tests"),
                color=alt.Color(
                    "outcome:N",
                    scale=alt.Scale(
                        domain=["passed", "warned", "failed"],
                        range=["#1a7f37", "#bf8700", "#cf222e"],
                    ),
                ),
                tooltip=["built_at", "outcome", "tests"],
            )
            .properties(height=240),
            width="stretch",
        )

st.subheader("Quarantine corrections")
corrections = query("""select transaction_id, original_issue, current_status, current_issue,
                              corrected_by, reason, submitted_at, correction_file
                       from marts.mart_quarantine_corrections order by submitted_at desc""")
if corrections.empty:
    st.write(
        "No corrections submitted yet. Use python -m retailflow.quarantine export / apply "
        "(see docs/operations-runbook.md)."
    )
else:
    status_counts = corrections["current_status"].value_counts()
    q1, q2, q3 = st.columns(3)
    q1.metric("Published", int(status_counts.get("published", 0)))
    q2.metric("Waiting for the next load", int(status_counts.get("pending_load", 0)))
    q3.metric("Rejected again", int(status_counts.get("still_quarantined", 0)))
    st.dataframe(corrections, hide_index=True, width="stretch")

st.subheader("Quarantine sample")
sample = query("""select transaction_id, dq_issue, transaction_ts_raw, product_id, quantity_raw,
                         unit_price_raw, _source_file, _source_row
                  from intermediate.quarantine_sales order by _source_file, _source_row
                  limit 200""")
st.dataframe(sample, hide_index=True, width="stretch")

with st.expander("All dbt test results"):
    st.dataframe(tests, hide_index=True, width="stretch")
