"""Streamlit UI for Cassandra-backed prediction monitoring."""

from __future__ import annotations

import logging
import time
from datetime import date, datetime

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.database import (
    MAX_QUERY_HOURS,
    PREDICTION_FILTERS,
    RISK_FILTERS,
    apply_filters,
    connect,
    fetch_by_hour,
    fetch_transaction,
)
from dashboard.metrics import calculate_kpis
from dashboard.settings import DashboardSettings
from simulator.event_schema import TRANSACTION_TYPES


LOGGER = logging.getLogger(__name__)
DEFAULT_ALERT_LIMIT = 100


@st.cache_resource(show_spinner=False)
def _connection(host, port, keyspace, username, password, timeout_seconds):
    settings = DashboardSettings(
        host=host,
        port=port,
        keyspace=keyspace,
        username=username,
        password=password,
        request_timeout_seconds=timeout_seconds,
    )
    return connect(settings)


def _record_frame(rows):
    frame = pd.DataFrame(rows)
    if frame.empty:
        return frame
    for column in (
        "step",
        "transaction_type",
        "amount",
        "fraud_probability",
        "predicted_class",
        "risk_category",
        "decision_threshold",
        "processing_timestamp",
        "model_version",
    ):
        if column not in frame:
            frame[column] = None
    frame["processing_timestamp"] = pd.to_datetime(
        frame["processing_timestamp"],
        errors="coerce",
    )
    frame["prediction_label"] = frame["predicted_class"].map(
        {1: "Predicted Fraud", 0: "Predicted Normal"}
    ).fillna("Unknown")
    return frame


def _display_record(record):
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "Transaction ID": record.get("transaction_id"),
                    "Step": record.get("step"),
                    "Transaction type": record.get("transaction_type"),
                    "Amount": record.get("amount"),
                    "Fraud probability": record.get("fraud_probability"),
                    "Predicted class": record.get("predicted_class"),
                    "Risk category": record.get("risk_category"),
                    "Decision threshold": record.get("decision_threshold"),
                    "Model version": record.get("model_version"),
                    "Processing timestamp": record.get("processing_timestamp"),
                }
            ]
        ),
        hide_index=True,
        width="stretch",
    )


def main():
    st.set_page_config(
        page_title="Financial Fraud Monitoring",
        page_icon="📊",
        layout="wide",
    )
    st.title("Financial Fraud Detection & Monitoring System")
    st.caption(
        "Near-real-time prediction monitoring powered by Kafka, Spark Structured "
        "Streaming, XGBoost, and Cassandra. Predictions are not confirmed fraud."
    )

    try:
        settings = DashboardSettings.from_env()
    except ValueError as error:
        st.error(f"Dashboard configuration is invalid: {error}")
        return

    today = date.today()
    with st.sidebar:
        st.header("Dashboard filters")
        st.subheader("Navigation")
        section = st.radio("View", ("Overview", "Transaction explorer"), index=0)
        date_selection = st.date_input(
            "Processing date range",
            value=(today, today),
            max_value=today,
            help="Queries date/hour Cassandra partitions; the maximum range is two days.",
        )
        if isinstance(date_selection, tuple):
            start_date, end_date = date_selection
        else:
            start_date = end_date = date_selection
        prediction_filter = st.selectbox("Prediction", PREDICTION_FILTERS)
        risk_filter = st.selectbox("Risk category", RISK_FILTERS)
        type_filter = st.selectbox(
            "Transaction type",
            ("All", *sorted(TRANSACTION_TYPES)),
        )
        auto_refresh = st.toggle("Auto-refresh", value=True)
        refresh_interval = st.slider(
            "Refresh interval (seconds)",
            min_value=5,
            max_value=60,
            value=max(5, min(60, settings.refresh_seconds)),
            disabled=not auto_refresh,
        )
        manual_refresh = st.button("Refresh now", width="stretch")
        if manual_refresh:
            st.rerun()
        st.caption(
            f"Selected: {prediction_filter} · {risk_filter} risk · {type_filter}"
        )

    if start_date > end_date:
        st.error("Choose a start date that is not after the end date.")
        return
    if (end_date - start_date).days * 24 + 24 > MAX_QUERY_HOURS:
        st.error("Choose a date range no longer than two days.")
        return

    view_key = (
        start_date,
        end_date,
        prediction_filter,
        risk_filter,
        type_filter,
    )

    def render():
        refresh_started = time.perf_counter()
        try:
            _, session = _connection(
                settings.host,
                settings.port,
                settings.keyspace,
                settings.username,
                settings.password,
                settings.request_timeout_seconds,
            )
            st.sidebar.success(f"Cassandra connected · {settings.host}:{settings.port}")
            if section == "Transaction explorer":
                filtered_rows = []
                alerts = []
            else:
                selected_table = (
                    settings.alerts_table
                    if prediction_filter == "Predicted Fraud"
                    else settings.predictions_table
                )
                predictions_result = fetch_by_hour(
                    session,
                    keyspace=settings.keyspace,
                    table=selected_table,
                    start_date=start_date,
                    end_date=end_date,
                )
                filtered_rows = apply_filters(
                    predictions_result.rows,
                    prediction=prediction_filter,
                    risk_category=risk_filter,
                    transaction_type=type_filter,
                )
                alert_result = (
                    predictions_result
                    if prediction_filter == "Predicted Fraud"
                    else fetch_by_hour(
                        session,
                        keyspace=settings.keyspace,
                        table=settings.alerts_table,
                        start_date=start_date,
                        end_date=end_date,
                        limit_per_hour=100,
                    )
                )
                alerts = apply_filters(
                    alert_result.rows,
                    prediction="Predicted Fraud",
                    risk_category=risk_filter,
                    transaction_type=type_filter,
                )[:DEFAULT_ALERT_LIMIT]
                st.session_state["dashboard_rows"] = (view_key, filtered_rows)
                st.session_state["dashboard_alerts"] = (view_key, alerts)
                st.session_state["dashboard_refreshed_at"] = datetime.now().astimezone()
                st.session_state["dashboard_refresh_duration_ms"] = (
                    time.perf_counter() - refresh_started
                ) * 1000
                timings = st.session_state.setdefault("dashboard_timings", [])
                timings.append(predictions_result.duration_ms)
                if alert_result is not predictions_result:
                    timings.append(alert_result.duration_ms)
                st.session_state["dashboard_timings"] = timings[-40:]
                st.sidebar.caption(
                    f"Last successful refresh: "
                    f"{st.session_state['dashboard_refreshed_at'].strftime('%H:%M:%S %Z')}"
                )
        except Exception:
            LOGGER.exception("Dashboard Cassandra refresh failed")
            st.sidebar.error("Cassandra unavailable or dashboard query failed.")
            st.warning(
                "Could not refresh data from Cassandra. Check the service and logs; "
                "the last successful view is shown when available."
            )
            previous = st.session_state.get("dashboard_rows")
            previous_alerts = st.session_state.get("dashboard_alerts")
            filtered_rows = (
                previous[1] if previous is not None and previous[0] == view_key else []
            )
            alerts = (
                previous_alerts[1]
                if previous_alerts is not None and previous_alerts[0] == view_key
                else []
            )
            last_refresh = st.session_state.get("dashboard_refreshed_at")
            if last_refresh:
                st.caption(
                    "Showing cached-in-session data from "
                    f"{last_refresh.strftime('%Y-%m-%d %H:%M:%S %Z')}."
                )

        if section == "Transaction explorer":
            st.subheader("Transaction explorer")
            with st.form("transaction_lookup"):
                transaction_id = st.text_input("Exact transaction ID")
                lookup = st.form_submit_button("Search transaction")
            if lookup and transaction_id.strip():
                try:
                    _, session = _connection(
                        settings.host,
                        settings.port,
                        settings.keyspace,
                        settings.username,
                        settings.password,
                        settings.request_timeout_seconds,
                    )
                    record, duration_ms = fetch_transaction(
                        session,
                        keyspace=settings.keyspace,
                        table=settings.lookup_table,
                        transaction_id=transaction_id,
                    )
                    timings = st.session_state.setdefault("lookup_timings", [])
                    timings.append(duration_ms)
                    st.session_state["lookup_timings"] = timings[-20:]
                    if record is None:
                        st.info("No prediction was found for that transaction ID.")
                    else:
                        _display_record(record)
                except Exception:
                    LOGGER.exception("Transaction ID lookup failed")
                    st.error("Transaction lookup failed. Check Cassandra connectivity.")
            elif lookup:
                st.info("Enter a transaction ID to search.")
            return

        frame = _record_frame(filtered_rows)
        kpis = calculate_kpis(filtered_rows)
        st.caption(
            "Metrics describe the bounded Cassandra results returned for the selected "
            "date range and filters. They are model predictions, not ground-truth fraud."
        )
        columns = st.columns(6)
        columns[0].metric("Predictions loaded", kpis["total"])
        columns[1].metric("Predicted fraud", kpis["predicted_fraud"])
        columns[2].metric("Predicted normal", kpis["predicted_normal"])
        columns[3].metric("Predicted fraud share", f"{kpis['fraud_percentage']:.2f}%")
        columns[4].metric(
            "Average fraud probability",
            (
                f"{kpis['average_probability']:.4f}"
                if kpis["average_probability"] is not None
                else "—"
            ),
        )
        columns[5].metric("High-risk predictions", kpis["high_risk"])

        if frame.empty:
            st.info(
                "No prediction records were returned for this date range and filter "
                "selection. Start the streaming pipeline or choose another range."
            )
        else:
            st.subheader("Prediction distribution")
            counts = (
                frame["prediction_label"]
                .value_counts()
                .rename_axis("Prediction")
                .reset_index(name="Transactions")
            )
            row1 = st.columns(2)
            row1[0].plotly_chart(
                px.pie(
                    counts,
                    names="Prediction",
                    values="Transactions",
                    title="Predicted fraud vs normal",
                    color="Prediction",
                    color_discrete_map={
                        "Predicted Fraud": "#c0392b",
                        "Predicted Normal": "#2471a3",
                    },
                ),
                width="stretch",
            )
            time_frame = frame.dropna(subset=["processing_timestamp"]).copy()
            if not time_frame.empty:
                time_frame["Hour"] = time_frame["processing_timestamp"].dt.floor("h")
                hourly = (
                    time_frame.groupby(["Hour", "prediction_label"])
                    .size()
                    .reset_index(name="Transactions")
                )
                row1[1].plotly_chart(
                    px.line(
                        hourly,
                        x="Hour",
                        y="Transactions",
                        color="prediction_label",
                        title="Predictions over time",
                        markers=True,
                        labels={"prediction_label": "Prediction"},
                    ),
                    width="stretch",
                )
            row2 = st.columns(2)
            fraud_time = time_frame[time_frame["predicted_class"] == 1]
            if fraud_time.empty:
                row2[0].info("No predicted fraud alerts in the selected results.")
            else:
                fraud_hourly = (
                    fraud_time.assign(
                        Hour=fraud_time["processing_timestamp"].dt.floor("h")
                    )
                    .groupby("Hour")
                    .size()
                    .reset_index(name="Predicted fraud")
                )
                row2[0].plotly_chart(
                    px.bar(
                        fraud_hourly,
                        x="Hour",
                        y="Predicted fraud",
                        title="Predicted fraud over time",
                    ),
                    width="stretch",
                )
            risk_counts = (
                frame["risk_category"]
                .fillna("Unknown")
                .value_counts()
                .rename_axis("Risk category")
                .reset_index(name="Transactions")
            )
            row2[1].plotly_chart(
                px.bar(
                    risk_counts,
                    x="Risk category",
                    y="Transactions",
                    title="Risk category distribution",
                    color="Risk category",
                ),
                width="stretch",
            )
            row3 = st.columns(2)
            type_counts = (
                frame["transaction_type"]
                .fillna("Unknown")
                .value_counts()
                .rename_axis("Transaction type")
                .reset_index(name="Transactions")
            )
            row3[0].plotly_chart(
                px.bar(
                    type_counts,
                    x="Transaction type",
                    y="Transactions",
                    title="Transaction types",
                ),
                width="stretch",
            )
            row3[1].plotly_chart(
                px.histogram(
                    frame.dropna(subset=["fraud_probability"]),
                    x="fraud_probability",
                    nbins=20,
                    title="Fraud probability distribution",
                    labels={"fraud_probability": "Fraud probability"},
                ),
                width="stretch",
            )

        st.subheader("Recent fraud alerts")
        if alerts:
            alert_frame = _record_frame(alerts).rename(
                columns={
                    "transaction_id": "Transaction ID",
                    "transaction_type": "Transaction type",
                    "amount": "Amount",
                    "fraud_probability": "Fraud probability",
                    "predicted_class": "Predicted class",
                    "risk_category": "Risk category",
                    "processing_timestamp": "Processing timestamp",
                }
            )
            st.dataframe(
                alert_frame[
                    [
                        "Transaction ID",
                        "Transaction type",
                        "Amount",
                        "Fraud probability",
                        "Predicted class",
                        "Risk category",
                        "Processing timestamp",
                    ]
                ],
                hide_index=True,
                width="stretch",
            )
            selected_alert_id = st.selectbox(
                "Inspect an alert",
                [row["transaction_id"] for row in alerts],
            )
            selected_alert = next(
                row for row in alerts if row["transaction_id"] == selected_alert_id
            )
            _display_record(selected_alert)
        else:
            st.info("No fraud alerts were found in the selected bounded date range.")

        with st.expander("Query and refresh diagnostics"):
            timings = st.session_state.get("dashboard_timings", [])
            lookup_timings = st.session_state.get("lookup_timings", [])
            refreshed = st.session_state.get("dashboard_refreshed_at")
            st.write(
                {
                    "Mean dashboard query latency (ms)": (
                        round(sum(timings) / len(timings), 2) if timings else None
                    ),
                    "Mean transaction lookup latency (ms)": (
                        round(sum(lookup_timings) / len(lookup_timings), 2)
                        if lookup_timings
                        else None
                    ),
                    "Last successful refresh": (
                        refreshed.isoformat() if refreshed else None
                    ),
                    "Last refresh duration (ms)": st.session_state.get(
                        "dashboard_refresh_duration_ms"
                    ),
                    "Auto-refresh": auto_refresh,
                    "Refresh interval seconds": refresh_interval,
                }
            )

    fragment = st.fragment(
        run_every=refresh_interval if auto_refresh else None,
    )
    fragment(render)()


if __name__ == "__main__":
    main()
