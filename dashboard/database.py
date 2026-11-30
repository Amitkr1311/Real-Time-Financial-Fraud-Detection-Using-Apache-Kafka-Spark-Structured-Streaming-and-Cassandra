"""Cassandra connection and dashboard query helpers."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Mapping

from dashboard.settings import DashboardSettings
from simulator.event_schema import TRANSACTION_TYPES


LOGGER = logging.getLogger(__name__)
MAX_QUERY_HOURS = 48
DEFAULT_LIMIT_PER_HOUR = 200
MAX_LIMIT_PER_HOUR = 500
MAX_DISPLAY_ROWS = 1000
PREDICTION_FILTERS = ("All", "Predicted Fraud", "Predicted Normal")
RISK_FILTERS = ("All", "high", "low")


@dataclass(frozen=True)
class QueryResult:
    rows: list[dict[str, Any]]
    duration_ms: float
    partitions_queried: int


def connect(settings: DashboardSettings):
    """Create one reusable Cassandra cluster/session pair for the dashboard."""
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster

    auth_provider = None
    if settings.username is not None and settings.password is not None:
        auth_provider = PlainTextAuthProvider(
            username=settings.username,
            password=settings.password,
        )
    cluster = Cluster(
        [settings.host],
        port=settings.port,
        connect_timeout=min(settings.request_timeout_seconds, 5.0),
        auth_provider=auth_provider,
    )
    try:
        session = cluster.connect(settings.keyspace)
        session.default_timeout = settings.request_timeout_seconds
        session.execute("SELECT release_version FROM system.local").one()
        return cluster, session
    except Exception:
        LOGGER.exception(
            "Could not connect dashboard to Cassandra at %s:%d",
            settings.host,
            settings.port,
        )
        cluster.shutdown()
        raise


def _validate_date_range(start_date: date, end_date: date) -> int:
    if not isinstance(start_date, date) or not isinstance(end_date, date):
        raise ValueError("Dashboard filters require valid start and end dates")
    if start_date > end_date:
        raise ValueError("Start date must not be after end date")
    hours = (end_date - start_date).days * 24 + 24
    if hours > MAX_QUERY_HOURS:
        raise ValueError(
            f"Choose a date range no longer than {MAX_QUERY_HOURS // 24} days"
        )
    return hours


def _as_record(row: Any) -> dict[str, Any]:
    if isinstance(row, Mapping):
        return dict(row)
    if hasattr(row, "_asdict"):
        return row._asdict()
    return {
        name: getattr(row, name)
        for name in (
            "transaction_id",
            "step",
            "transaction_type",
            "amount",
            "fraud_probability",
            "predicted_class",
            "risk_category",
            "decision_threshold",
            "processing_timestamp",
            "model_version",
        )
    }


def _hour_partitions(start_date: date, hours: int):
    start = datetime.combine(start_date, datetime.min.time())
    for offset in range(hours):
        current = start + timedelta(hours=offset)
        yield current.date(), current.hour


def fetch_by_hour(
    session,
    *,
    keyspace: str,
    table: str,
    start_date: date,
    end_date: date,
    limit_per_hour: int = DEFAULT_LIMIT_PER_HOUR,
) -> QueryResult:
    """Read only bounded date/hour partitions; never scan a whole table."""
    hours = _validate_date_range(start_date, end_date)
    if isinstance(limit_per_hour, bool) or not 1 <= limit_per_hour <= MAX_LIMIT_PER_HOUR:
        raise ValueError(
            f"limit_per_hour must be between 1 and {MAX_LIMIT_PER_HOUR}"
        )
    statement = session.prepare(
        f"SELECT transaction_id, step, transaction_type, amount, "
        f"fraud_probability, predicted_class, risk_category, "
        f"decision_threshold, processing_timestamp, model_version "
        f"FROM {keyspace}.{table} "
        "WHERE processing_date = ? AND hour_bucket = ? "
        f"LIMIT {limit_per_hour}"
    )
    started = time.perf_counter()
    requests = [
        session.execute_async(statement, (processing_date, hour))
        for processing_date, hour in _hour_partitions(start_date, hours)
    ]
    deduplicated: dict[str, dict[str, Any]] = {}
    for request in requests:
        for raw_row in request.result():
            row = _as_record(raw_row)
            transaction_id = row["transaction_id"]
            previous = deduplicated.get(transaction_id)
            row_timestamp = row.get("processing_timestamp") or datetime.min
            previous_timestamp = (
                previous.get("processing_timestamp") or datetime.min
                if previous is not None
                else datetime.min
            )
            if (
                previous is None
                or row_timestamp > previous_timestamp
            ):
                deduplicated[transaction_id] = row
    rows = sorted(
        deduplicated.values(),
        key=lambda item: (
            item.get("processing_timestamp") or datetime.min,
            item.get("transaction_id") or "",
        ),
        reverse=True,
    )
    return QueryResult(
        rows=rows[:MAX_DISPLAY_ROWS],
        duration_ms=(time.perf_counter() - started) * 1000,
        partitions_queried=len(requests),
    )


def apply_filters(
    rows: list[dict[str, Any]],
    *,
    prediction: str = "All",
    risk_category: str = "All",
    transaction_type: str = "All",
) -> list[dict[str, Any]]:
    if prediction not in PREDICTION_FILTERS:
        raise ValueError(f"Unsupported prediction filter: {prediction!r}")
    if risk_category not in RISK_FILTERS:
        raise ValueError(f"Unsupported risk category: {risk_category!r}")
    if transaction_type != "All" and transaction_type not in TRANSACTION_TYPES:
        raise ValueError(f"Unsupported transaction type: {transaction_type!r}")

    result = rows
    if prediction == "Predicted Fraud":
        result = [row for row in result if row.get("predicted_class") == 1]
    elif prediction == "Predicted Normal":
        result = [row for row in result if row.get("predicted_class") == 0]
    if risk_category != "All":
        result = [
            row for row in result if row.get("risk_category") == risk_category
        ]
    if transaction_type != "All":
        result = [
            row for row in result if row.get("transaction_type") == transaction_type
        ]
    return result


def fetch_transaction(session, *, keyspace: str, table: str, transaction_id: str):
    normalized_id = transaction_id.strip()
    if not normalized_id:
        raise ValueError("Enter a transaction ID")
    statement = session.prepare(
        f"SELECT transaction_id, step, transaction_type, amount, "
        f"fraud_probability, predicted_class, risk_category, "
        f"decision_threshold, processing_timestamp, model_version "
        f"FROM {keyspace}.{table} WHERE transaction_id = ?"
    )
    started = time.perf_counter()
    row = session.execute(statement, (normalized_id,)).one()
    return (
        _as_record(row) if row is not None else None,
        (time.perf_counter() - started) * 1000,
    )
