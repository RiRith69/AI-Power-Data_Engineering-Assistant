"""Streamlit runs on the server. Only sanitized measurements reach the browser."""

import asyncio
from datetime import datetime, timezone

import streamlit as st

from ai_assistant.agent import ask
from monitoring.services import overview

st.set_page_config(
    page_title="HRM | Pipeline monitor", page_icon=":material/monitor_heart:", layout="wide"
)

with st.sidebar:
    st.header("HRM Observatory")
    st.caption("DATA ENGINEERING  /  OPERATIONS")
    page = st.radio("Workspace", ["Monitoring", "Assistant"], label_visibility="collapsed")
    st.divider()
    st.caption("Read-only access · Bangkok business calendar · Metrics in UTC")
    st.caption("PostgreSQL → Debezium → Kafka → Spark → Warehouse")


def dashboard():
    title, button = st.columns([5, 1])
    title.title("Pipeline health")
    if (
        button.button("Refresh", icon=":material/refresh:", type="primary")
        or "report" not in st.session_state
    ):
        with st.spinner("Checking the pipeline…"):
            st.session_state.report = overview()
            st.session_state.checked = datetime.now(timezone.utc).strftime(
                "%d %b %Y · %H:%M:%S UTC"
            )
    result = st.session_state.report
    checks = result["checks"]
    st.caption("Last checked " + st.session_state.checked + " · Refresh for a new snapshot")
    if result["problems"]:
        st.warning("Check " + ", ".join(result["problems"]))
    else:
        st.success("All monitored checks passed at the last refresh.")
    cols = st.columns(5)
    for col, key, label in zip(
        cols,
        ["source", "debezium", "kafka", "spark", "warehouse"],
        ["01   Source", "02   Debezium", "03   Kafka", "04   Spark", "05   Warehouse"],
    ):
        check = checks[key]
        col.metric(label, check["status"].capitalize(), border=True)
    flow, warehouse, quality, errors = st.tabs(
        ["Live pipeline", "Warehouse", "Data quality", "Errors"]
    )
    with flow:
        left, right = st.columns([3, 2], gap="large")
        with left:
            st.subheader("Kafka activity")
            topics = checks["kafka"].get("topics", [])
            pending = checks["lag"].get("spark_backlog", {})
            if topics:
                st.dataframe(
                    [{**row, "backlog": pending.get(row["topic"])} for row in topics],
                    hide_index=True,
                    width="stretch",
                )
                st.caption(
                    "Events are sampled over one second. Backlog compares Kafka with committed warehouse positions. A quiet interval can be normal."
                )
            else:
                st.warning("Kafka topic data unavailable.")
            st.subheader("Change capture")
            c = checks["debezium"]
            st.write(
                "Connector",
                c.get("connector", "Unavailable"),
                " · Tasks",
                ", ".join(c.get("tasks", [])) or "Unavailable",
            )
            st.write("Replication slot active", checks["source"].get("cdc_active", "Unknown"))
        with right:
            st.subheader("Spark streaming")
            query = checks["spark"]
            st.write((query.get("query") or {}).get("message", "Query unavailable"))
            progress = query.get("progress") or {}
            a, b = st.columns(2)
            a.metric("Last observed batch", progress.get("batchId"))
            b.metric("Input rows", progress.get("numInputRows"))
            st.metric(
                "Rows processed per second",
                round(progress["processedRowsPerSecond"], 1)
                if progress.get("processedRowsPerSecond") is not None
                else None,
            )
            st.caption(progress.get("timestamp", "Waiting for progress"))
            st.caption("Batch metrics describe the last observed nonempty batch.")
    with warehouse:
        st.subheader("Table freshness")
        rows = checks["freshness"].get("tables")
        if rows:
            st.dataframe(
                sorted(rows, key=lambda row: row["age_seconds"] or 0, reverse=True),
                width="stretch",
                hide_index=True,
            )
            st.caption(
                "Active records exclude deleted rows and unknown dimension members. Last change includes soft deletes."
            )
        else:
            st.warning("Warehouse statistics unavailable.")
    with quality:
        for col, key, title in zip(
            st.columns(2), ["source_quality", "warehouse_quality"], ["Source", "Warehouse"]
        ):
            col.subheader(title)
            if "checks" in checks[key]:
                col.dataframe(
                    [{"rule": rule, **item} for rule, item in checks[key]["checks"].items()],
                    hide_index=True,
                    width="stretch",
                )
            else:
                col.warning("Validation unavailable.")
    with errors:
        for key, check in checks.items():
            if check["status"] != "healthy":
                st.write(key)
                st.json(check)
        if checks["errors"].get("spark_errors"):
            st.subheader("Recent Spark errors")
            st.dataframe(checks["errors"]["spark_errors"], hide_index=True, width="stretch")
        rejected = checks["errors"].get("rejected")
        if rejected:
            st.dataframe(rejected, hide_index=True, width="stretch")
        elif rejected == []:
            st.caption("No rejected events recorded.")
    with st.expander("Inspect measurements"):
        st.json(result, expanded=False)


def chat():
    st.title("Pipeline assistant")
    st.caption("Ask about current measurements. Each question starts a fresh investigation.")
    if st.button("Clear conversation"):
        st.session_state.messages = []
    history = st.session_state.setdefault("messages", [])
    for role, text, evidence in history:
        with st.chat_message(role):
            st.text(text)
            if evidence:
                with st.expander("Tool results"):
                    st.json(evidence)
    if question := st.chat_input("Why is attendance not updating?", max_chars=2000):
        st.chat_message("user").text(question)
        with st.chat_message("assistant"):
            with st.spinner("Checking monitoring evidence…"):
                answer, evidence = asyncio.run(ask(question))
            st.text(answer)
            if evidence:
                with st.expander("Tool results"):
                    st.json(evidence)
        history.extend([("user", question, []), ("assistant", answer, evidence)])
        del history[:-20]


if page == "Monitoring":
    dashboard()
else:
    chat()
