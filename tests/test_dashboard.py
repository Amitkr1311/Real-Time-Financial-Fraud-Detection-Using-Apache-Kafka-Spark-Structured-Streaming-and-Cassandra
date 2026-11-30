from datetime import date, datetime

import pytest

from dashboard.database import (
    MAX_QUERY_HOURS,
    apply_filters,
    fetch_by_hour,
    fetch_transaction,
)
from dashboard.metrics import calculate_kpis
from dashboard.settings import DashboardSettings


def _record(
    transaction_id="tx-1",
    predicted_class=1,
    risk_category="high",
    transaction_type="TRANSFER",
    probability=0.99,
    **overrides,
):
    record = {
        "transaction_id": transaction_id,
        "step": 25,
        "transaction_type": transaction_type,
        "amount": 100.0,
        "fraud_probability": probability,
        "predicted_class": predicted_class,
        "risk_category": risk_category,
        "decision_threshold": 0.982893168926239,
        "processing_timestamp": datetime(2026, 11, 30, 12, 0),
        "model_version": "test-model",
    }
    record.update(overrides)
    return record


class _Future:
    def __init__(self, rows):
        self._rows = rows

    def result(self):
        return self._rows


class _Result(_Future):
    def one(self):
        return self._rows[0] if self._rows else None


class _Session:
    def __init__(self, rows=None):
        self.rows = rows or []
        self.prepared = []
        self.executions = []

    def prepare(self, query):
        self.prepared.append(query)
        return query

    def execute_async(self, statement, values):
        self.executions.append((statement, values))
        date_arg, hour_arg = values
        matching = [
            row
            for row in self.rows
            if row["processing_timestamp"].date() == date_arg
            and row["processing_timestamp"].hour == hour_arg
        ]
        return _Future(matching)

    def execute(self, statement, values):
        self.executions.append((statement, values))
        result = next(
            (row for row in self.rows if row["transaction_id"] == values[0]),
            None,
        )
        return _Result([result] if result else [])


def test_bounded_hour_query_uses_partition_keys_and_limit():
    record = _record()
    session = _Session([record])
    result = fetch_by_hour(
        session,
        keyspace="fraud_detection",
        table="dashboard_predictions_by_hour",
        start_date=date(2026, 11, 30),
        end_date=date(2026, 11, 30),
    )

    assert result.rows == [record]
    assert result.partitions_queried == 24
    assert len(session.executions) == 24
    assert "WHERE processing_date = ? AND hour_bucket = ?" in session.prepared[0]
    assert "LIMIT 200" in session.prepared[0]
    assert "ALLOW FILTERING" not in session.prepared[0]


def test_date_range_must_be_valid_and_bounded():
    session = _Session()
    with pytest.raises(ValueError, match="Start date"):
        fetch_by_hour(
            session,
            keyspace="fraud_detection",
            table="dashboard_predictions_by_hour",
            start_date=date(2026, 12, 1),
            end_date=date(2026, 11, 30),
        )
    with pytest.raises(ValueError, match="no longer than"):
        fetch_by_hour(
            session,
            keyspace="fraud_detection",
            table="dashboard_predictions_by_hour",
            start_date=date(2026, 11, 28),
            end_date=date(2026, 11, 30),
        )
    assert MAX_QUERY_HOURS == 48


def test_limit_is_validated_before_cassandra_query():
    with pytest.raises(ValueError, match="limit_per_hour"):
        fetch_by_hour(
            _Session(),
            keyspace="fraud_detection",
            table="dashboard_predictions_by_hour",
            start_date=date(2026, 11, 30),
            end_date=date(2026, 11, 30),
            limit_per_hour=0,
        )


def test_prediction_risk_and_type_filters_apply_to_bounded_records():
    rows = [
        _record("fraud-transfer"),
        _record(
            "fraud-cashout",
            transaction_type="CASH_OUT",
        ),
        _record(
            "normal-payment",
            predicted_class=0,
            risk_category="low",
            transaction_type="PAYMENT",
            probability=0.02,
        ),
    ]

    assert [
        row["transaction_id"]
        for row in apply_filters(rows, prediction="Predicted Fraud")
    ] == ["fraud-transfer", "fraud-cashout"]
    assert [
        row["transaction_id"]
        for row in apply_filters(rows, risk_category="low")
    ] == ["normal-payment"]
    assert [
        row["transaction_id"]
        for row in apply_filters(rows, transaction_type="CASH_OUT")
    ] == ["fraud-cashout"]
    assert [
        row["transaction_id"]
        for row in apply_filters(
            rows,
            prediction="Predicted Normal",
            risk_category="low",
            transaction_type="PAYMENT",
        )
    ] == ["normal-payment"]


@pytest.mark.parametrize(
    ("filters", "message"),
    [
        ({"prediction": "maybe"}, "prediction filter"),
        ({"risk_category": "critical"}, "risk category"),
        ({"transaction_type": "UNKNOWN"}, "transaction type"),
    ],
)
def test_unsupported_filters_are_rejected(filters, message):
    with pytest.raises(ValueError, match=message):
        apply_filters([], **filters)


def test_kpis_use_only_available_prediction_fields():
    values = calculate_kpis(
        [
            _record("one"),
            _record(
                "two",
                predicted_class=0,
                risk_category="low",
                probability=0.2,
            ),
            {"predicted_class": None, "fraud_probability": None},
        ]
    )

    assert values == {
        "total": 3,
        "predicted_fraud": 1,
        "predicted_normal": 1,
        "fraud_percentage": pytest.approx(100 / 3),
        "average_probability": pytest.approx(0.595),
        "high_risk": 1,
    }


def test_empty_kpis_are_zero_without_fabricated_values():
    assert calculate_kpis([]) == {
        "total": 0,
        "predicted_fraud": 0,
        "predicted_normal": 0,
        "fraud_percentage": 0.0,
        "average_probability": None,
        "high_risk": 0,
    }


def test_transaction_lookup_uses_exact_primary_key_and_handles_missing_row():
    record = _record()
    session = _Session([record])
    found, duration = fetch_transaction(
        session,
        keyspace="fraud_detection",
        table="fraud_predictions",
        transaction_id=" tx-1 ",
    )

    assert found["transaction_id"] == "tx-1"
    assert duration >= 0
    assert session.executions[-1][1] == ("tx-1",)
    assert "WHERE transaction_id = ?" in session.prepared[-1]

    missing, _ = fetch_transaction(
        session,
        keyspace="fraud_detection",
        table="fraud_predictions",
        transaction_id="not-found",
    )
    assert missing is None
    with pytest.raises(ValueError, match="transaction ID"):
        fetch_transaction(
            session,
            keyspace="fraud_detection",
            table="fraud_predictions",
            transaction_id="  ",
        )


def test_settings_validate_identifier_and_auth_pair(monkeypatch):
    monkeypatch.setenv("CASSANDRA_DASHBOARD_TABLE", "bad-name")
    with pytest.raises(ValueError, match="simple CQL identifier"):
        DashboardSettings.from_env()
    monkeypatch.setenv("CASSANDRA_DASHBOARD_TABLE", "dashboard_predictions_by_hour")
    monkeypatch.setenv("CASSANDRA_USERNAME", "dashboard")
    monkeypatch.delenv("CASSANDRA_PASSWORD", raising=False)
    with pytest.raises(ValueError, match="Set both"):
        DashboardSettings.from_env()
