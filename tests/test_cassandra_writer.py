from datetime import datetime

import pytest

from config.settings import CassandraSettings
from spark.cassandra_writer import (
    CASSANDRA_COLUMNS,
    _schema_statements,
    prediction_values,
    write_predictions,
)


def _record(**overrides):
    record = {
        "transaction_id": "paysim-0000042",
        "step": 42,
        "type": "TRANSFER",
        "amount": 1250.75,
        "fraud_probability": 0.991,
        "predicted_class": 1,
        "risk_category": "high",
        "decision_threshold": 0.982893168926239,
        "processing_timestamp": datetime(2026, 1, 2, 3, 4, 5),
    }
    record.update(overrides)
    return record


def test_cassandra_schema_has_only_prediction_fields_and_transaction_lookup_key():
    settings = CassandraSettings()
    statements = _schema_statements(settings)
    keyspace_statement, table_statement = statements[:2]

    assert "CREATE KEYSPACE IF NOT EXISTS fraud_detection" in keyspace_statement
    assert "'class': 'SimpleStrategy'" in keyspace_statement
    assert "'replication_factor': 1" in keyspace_statement
    assert "CREATE TABLE IF NOT EXISTS fraud_detection.fraud_predictions" in table_statement
    assert "transaction_id text PRIMARY KEY" in table_statement
    for declaration in (
        "step int",
        "transaction_type text",
        "amount double",
        "fraud_probability double",
        "predicted_class int",
        "risk_category text",
        "decision_threshold double",
        "processing_timestamp timestamp",
        "model_version text",
    ):
        assert declaration in table_statement
    for excluded in ("isFraud", "nameOrig", "newBalanceOrig", "newBalanceDest"):
        assert excluded not in table_statement
    assert CASSANDRA_COLUMNS == (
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
    assert len(statements) == 4
    dashboard_table = statements[2]
    alert_table = statements[3]
    for statement, table in (
        (dashboard_table, "dashboard_predictions_by_hour"),
        (alert_table, "fraud_alerts_by_hour"),
    ):
        assert f"CREATE TABLE IF NOT EXISTS fraud_detection.{table}" in statement
        assert "PRIMARY KEY ((processing_date, hour_bucket), processing_timestamp, transaction_id)" in statement
        assert "CLUSTERING ORDER BY (processing_timestamp DESC, transaction_id ASC)" in statement


def test_prediction_conversion_preserves_id_risk_threshold_timestamp_and_types():
    record = _record()
    values = prediction_values(record, "paysim-model:271")

    assert values == (
        "paysim-0000042",
        42,
        "TRANSFER",
        1250.75,
        0.991,
        1,
        "high",
        0.982893168926239,
        record["processing_timestamp"],
        "paysim-model:271",
    )
    assert isinstance(values[0], str)
    assert isinstance(values[1], int)
    assert isinstance(values[3], float)
    assert isinstance(values[4], float)
    assert isinstance(values[5], int)
    assert isinstance(values[8], datetime)


def test_repeated_transaction_id_produces_the_same_primary_key_values():
    first = prediction_values(_record(), "paysim-model:271")
    retry = prediction_values(_record(), "paysim-model:271")

    assert first[0] == retry[0] == "paysim-0000042"
    assert first == retry


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"transaction_id": None}, "transaction_id"),
        ({"step": 0}, "step"),
        ({"amount": float("nan")}, "amount"),
        ({"fraud_probability": 1.01}, "fraud_probability"),
        ({"predicted_class": 2}, "predicted_class"),
        ({"predicted_class": None}, "predicted_class"),
        ({"risk_category": "low"}, "risk_category"),
        ({"risk_category": None}, "risk_category"),
        ({"decision_threshold": float("inf")}, "decision_threshold"),
        ({"processing_timestamp": None}, "processing_timestamp"),
    ],
)
def test_invalid_or_null_prediction_values_are_rejected(changes, message):
    with pytest.raises(ValueError, match=message):
        prediction_values(_record(**changes), "paysim-model:271")


def test_empty_batch_is_a_no_op():
    result = write_predictions(
        None,
        batch_id=7,
        settings=CassandraSettings(),
        model_version="paysim-model:271",
        expected_count=0,
    )

    assert result.rows_written == 0
    assert result.duration_seconds == 0
