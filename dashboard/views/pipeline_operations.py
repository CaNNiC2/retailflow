import altair as alt
import pandas as pd
import streamlit as st

from dashboard.data import SETTINGS, WAREHOUSE, query, show

st.title("Pipeline Operations")

# ---- end-to-end pipeline runs ---------------------------------------------------
st.subheader("Pipeline runs")
st.caption(
    "Source: ops.pipeline_runs. One row per run of python -m retailflow.pipeline, from the "
    "command line or GitHub Actions. SKIPPED means another run held the lock."
)
pipeline_runs = query("""select run_id, triggered_by, mode, status, started_at, duration_s,
                                files_loaded, rows_loaded, dbt_attempts, failed_step,
                                error_message
                         from ops.pipeline_runs order by started_at desc limit 50""")
if pipeline_runs.empty:
    st.info("No pipeline runs recorded yet.")
else:
    finished = pipeline_runs[pipeline_runs["status"] != "RUNNING"]
    failed = finished[finished["status"].isin(["FAILED", "PARTIAL"])]
    p1, p2, p3, p4 = st.columns(4)
    p1.metric("Runs recorded", len(finished))
    p2.metric("Succeeded", int((finished["status"] == "SUCCESS").sum()))
    p3.metric("Failed or partial", len(failed))
    p4.metric(
        "Median duration (s)",
        f"{finished['duration_s'].median():.1f}" if not finished.empty else "-",
    )
    chart = pipeline_runs.assign(started_at=pd.to_datetime(pipeline_runs["started_at"]))
    st.altair_chart(
        alt.Chart(chart)
        .mark_circle(size=90)
        .encode(
            x=alt.X("started_at:T", title="started (UTC)"),
            y=alt.Y("duration_s:Q", title="duration (s)"),
            color=alt.Color(
                "status:N",
                scale=alt.Scale(
                    domain=["SUCCESS", "PARTIAL", "FAILED", "SKIPPED", "RUNNING"],
                    range=["#1a7f37", "#bf8700", "#cf222e", "#8c959f", "#0969da"],
                ),
            ),
            tooltip=["status", "triggered_by", "duration_s", "failed_step", "error_message"],
        )
        .properties(height=220),
        width="stretch",
    )
    if not failed.empty:
        st.caption("Failures and what happened next")
        ordered = pipeline_runs.sort_values("started_at").reset_index(drop=True)
        recovery = []
        for idx, run in ordered.iterrows():
            if run["status"] not in ("FAILED", "PARTIAL"):
                continue
            later = ordered.iloc[idx + 1 :]
            fixed = later[later["status"] == "SUCCESS"].head(1)
            recovery.append(
                {
                    "failed_at": run["started_at"],
                    "status": run["status"],
                    "failed_step": run["failed_step"],
                    "error_message": run["error_message"],
                    "recovered_at": fixed["started_at"].iloc[0] if not fixed.empty else None,
                }
            )
        st.dataframe(
            pd.DataFrame(recovery).sort_values("failed_at", ascending=False),
            hide_index=True,
            width="stretch",
        )
    with st.expander("All pipeline runs"):
        st.dataframe(pipeline_runs, hide_index=True, width="stretch")

# ---- ingestion -------------------------------------------------------------
runs = query("""select run_id, mode, status, started_at, finished_at, files_loaded,
                       files_skipped, files_failed, rows_loaded, error_message
                from ops.ingestion_runs order by started_at desc limit 20""")
st.subheader("Ingestion runs")
if runs.empty:
    st.info("No ingestion runs recorded yet.")
else:
    latest = runs.iloc[0]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Last run status", latest["status"])
    c2.metric("Last run rows loaded", f"{int(latest['rows_loaded'] or 0):,}")
    c3.metric(
        "Runs with failures (last 20)", int((runs["status"].isin(["FAILED", "PARTIAL"])).sum())
    )
    c4.metric(
        "Last run started (UTC)", pd.Timestamp(latest["started_at"]).strftime("%Y-%m-%d %H:%M")
    )
    st.dataframe(runs, hide_index=True, width="stretch")

problems = query("""select file_name, entity, status, attempts, error_message, updated_at
                    from ops.ingestion_files where status <> 'LOADED'
                    order by updated_at desc""")
st.subheader("Rejected or failed files")
if problems.empty:
    st.success("No rejected or failed files.")
else:
    st.dataframe(problems, hide_index=True, width="stretch")

# ---- dbt -------------------------------------------------------------------
st.subheader("dbt invocations")
TESTS = "resource_type in ('test', 'unit_test')"
invocations = query(f"""
    select invocation_id, min(generated_at) as generated_at,
           count_if(resource_type = 'model' and status = 'success') as models_ok,
           count_if(resource_type = 'model' and status <> 'success') as models_failed,
           count_if({TESTS} and status = 'pass') as tests_passed,
           count_if(status = 'warn') as warnings,
           count_if({TESTS} and status in ('fail', 'error')) as tests_failed,
           round(sum(execution_time_s), 1) as total_execution_s
    from ops.dbt_run_results
    group by invocation_id order by generated_at desc limit 20""")
st.dataframe(invocations, hide_index=True, width="stretch")

model_times = query("""
    select node_name, execution_time_s from ops.dbt_run_results
    where resource_type = 'model'
      and invocation_id = (select invocation_id from ops.dbt_run_results
                           where resource_type = 'model' order by generated_at desc limit 1)
    order by execution_time_s desc limit 15""")
if not model_times.empty:
    st.subheader("Model build times (latest dbt build)")
    st.altair_chart(
        alt.Chart(model_times)
        .mark_bar(color="#8250df")
        .encode(
            x=alt.X("execution_time_s:Q", title="seconds"),
            y=alt.Y("node_name:N", sort="-x", title=None),
        )
        .properties(height=320),
        width="stretch",
    )

# ---- Snowflake warehouse ---------------------------------------------------
st.subheader("Warehouse, query performance and credits")
if SETTINGS.is_demo:
    st.info(
        "These metrics come from Snowflake (SHOW WAREHOUSES, INFORMATION_SCHEMA query "
        "history, ACCOUNT_USAGE metering, resource monitors). Demo mode runs on DuckDB, so "
        "nothing is shown here rather than simulated numbers. Switch RETAILFLOW_MODE to "
        "snowflake to populate this section."
    )
    st.stop()

wh = show(f"SHOW WAREHOUSES LIKE '{WAREHOUSE}'")
if not wh.empty:
    row = wh.iloc[0]
    w1, w2, w3, w4 = st.columns(4)
    w1.metric("State", row.get("state"))
    w2.metric("Size", row.get("size"))
    w3.metric("Auto-suspend (s)", row.get("auto_suspend"))
    w4.metric("Resource monitor", row.get("resource_monitor"))

rm = show("SHOW RESOURCE MONITORS LIKE 'RETAILFLOW_RM'")
if not rm.empty:
    cols = [
        c
        for c in [
            "name",
            "credit_quota",
            "used_credits",
            "remaining_credits",
            "frequency",
            "notify_at",
            "suspend_at",
            "suspend_immediately_at",
        ]
        if c in rm.columns
    ]
    st.caption("Resource monitor")
    st.dataframe(rm[cols], hide_index=True, width="stretch")

perf = query(f"""
    select query_tag, execution_status, count(*) as queries,
           round(avg(total_elapsed_time) / 1000, 2) as avg_elapsed_s,
           round(max(total_elapsed_time) / 1000, 2) as max_elapsed_s,
           round(sum(queued_overload_time) / 1000, 2) as queued_s
    from table(information_schema.query_history_by_warehouse(
         warehouse_name => '{WAREHOUSE}', result_limit => 1000))
    group by 1, 2 order by queries desc""")
st.caption("Query performance by query tag (last 7 days, INFORMATION_SCHEMA)")
st.dataframe(perf, hide_index=True, width="stretch")

try:
    credits = query(f"""
        select to_date(start_time) as usage_date, sum(credits_used) as credits_used
        from snowflake.account_usage.warehouse_metering_history
        where warehouse_name = '{WAREHOUSE}'
          and start_time >= dateadd('day', -30, current_timestamp())
        group by 1 order by 1""")
    st.caption("Credits used per day (ACCOUNT_USAGE, can lag by up to 3 hours)")
    if credits.empty:
        st.write("No metered usage in the last 30 days yet.")
    else:
        st.bar_chart(credits, x="usage_date", y="credits_used")
except Exception as exc:  # role may lack SNOWFLAKE.USAGE_VIEWER
    st.warning(f"Credit history not accessible with the analyst role: {exc}")
