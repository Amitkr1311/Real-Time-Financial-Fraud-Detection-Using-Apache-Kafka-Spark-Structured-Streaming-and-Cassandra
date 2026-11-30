"""Validated, retry-safe writes for scored Spark micro-batches."""

from __future__ import annotations

import logging
import math
import re
import time
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterable

from config.settings import CassandraSettings
from simulator.event_schema import TRANSACTION_TYPES

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, Row
    from pyspark.sql.column import Column


LOGGER = logging.getLogger(__name__)
MAX_IN_FLIGHT_WRITES_PER_PARTITION = 128
PREDICTION_COLUMNS = (
    "transaction_id",
    "step",
    "type",
    "amount",
    "fraud_probability",
    "predicted_class",
    "risk_category",
    "decision_threshold",
    "processing_timestamp",
)
CASSANDRA_COLUMNS = (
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
_IDENTIFIER = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")


@dataclass(frozen=True)
class CassandraWriteResult:
    rows_written: int
    duration_seconds: float


def _validate_identifier(value: str, name: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"{name} must be a simple CQL identifier")
    return value


def _qualified_table(settings: CassandraSettings) -> str:
    keyspace = _validate_identifier(settings.keyspace, "CASSANDRA_KEYSPACE")
    table = _validate_identifier(settings.table, "CASSANDRA_TABLE")
    return f"{keyspace}.{table}"


def _create_cluster(settings: CassandraSettings):
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster

    auth_provider = None
    if settings.username is not None and settings.password is not None:
        auth_provider = PlainTextAuthProvider(
            username=settings.username,
            password=settings.password,
        )
    return Cluster(
        [settings.host],
        port=settings.port,
        connect_timeout=settings.connect_timeout_seconds,
        auth_provider=auth_provider,
    )


def _schema_statements(settings: CassandraSettings) -> tuple[str, ...]:
    table = _qualified_table(settings)
    dashboard_table = _validate_identifier(
        settings.dashboard_table,
        "CASSANDRA_DASHBOARD_TABLE",
    )
    alerts_table = _validate_identifier(
        settings.alerts_table,
        "CASSANDRA_ALERTS_TABLE",
    )
    schema_dir = Path(__file__).resolve().parents[1] / "cassandra"
    statements: list[str] = []
    for schema_path in (schema_dir / "schema.cql", schema_dir / "dashboard_schema.cql"):
        schema = schema_path.read_text(encoding="utf-8")
        schema = schema.replace(
            "CREATE KEYSPACE IF NOT EXISTS fraud_detection",
            f"CREATE KEYSPACE IF NOT EXISTS {settings.keyspace}",
        )
        schema = schema.replace("fraud_detection.fraud_predictions", table)
        schema = schema.replace(
            "fraud_detection.dashboard_predictions_by_hour",
            f"{settings.keyspace}.{dashboard_table}",
        )
        schema = schema.replace(
            "fraud_detection.fraud_alerts_by_hour",
            f"{settings.keyspace}.{alerts_table}",
        )
        schema = schema.replace("fraud_detection.", f"{settings.keyspace}.")
        statements.extend(
            statement.strip()
            for statement in schema.split(";")
            if statement.strip()
        )
    if len(statements) != 4:
        raise ValueError(f"Expected four Cassandra schema statements in {schema_dir}")
    return tuple(statements)


def ensure_schema(settings: CassandraSettings) -> None:
    """Wait for Cassandra and create the local keyspace/table idempotently."""
    statements = _schema_statements(settings)
    last_error: Exception | None = None
    cluster = None
    session = None
    for attempt in range(1, settings.connect_retries + 1):
        try:
            cluster = _create_cluster(settings)
            session = cluster.connect()
            session.default_timeout = settings.request_timeout_seconds
            break
        except Exception as error:
            last_error = error
            LOGGER.warning(
                "Cassandra readiness attempt %d/%d failed for %s:%d: %s",
                attempt,
                settings.connect_retries,
                settings.host,
                settings.port,
                error,
                exc_info=True,
            )
            if session is not None:
                session.shutdown()
                session = None
            if cluster is not None:
                cluster.shutdown()
                cluster = None
            if attempt < settings.connect_retries:
                time.sleep(settings.retry_delay_seconds * min(attempt, 5))
            else:
                raise RuntimeError(
                    f"Cassandra did not become ready after "
                    f"{settings.connect_retries} attempt(s)"
                ) from error

    if session is None or cluster is None:
        raise RuntimeError("Cassandra readiness failed") from last_error
    try:
        for statement in statements:
            session.execute(statement)
        LOGGER.info(
            "Cassandra prediction and dashboard schemas ready in %s",
            settings.keyspace,
        )
    except Exception as error:
        LOGGER.exception(
            "Cassandra schema creation failed for %s.%s",
            settings.keyspace,
            settings.table,
        )
        raise RuntimeError(
            f"Cassandra schema creation failed for "
            f"{settings.keyspace}.{settings.table}"
        ) from error
    finally:
        session.shutdown()
        cluster.shutdown()


def _finite_number(
    value: Any,
    field: str,
    *,
    minimum: float,
    maximum: float | None = None,
) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be numeric")
    result = float(value)
    if not math.isfinite(result) or result < minimum:
        raise ValueError(f"{field} must be finite and at least {minimum}")
    if maximum is not None and result > maximum:
        raise ValueError(f"{field} must not exceed {maximum}")
    return result


def prediction_values(record: Row | dict[str, Any], model_version: str) -> tuple[Any, ...]:
    """Validate one scored row and return its exact Cassandra column order."""
    transaction_id = record["transaction_id"]
    step = record["step"]
    transaction_type = record["type"]
    predicted_class = record["predicted_class"]
    risk_category = record["risk_category"]
    processing_timestamp = record["processing_timestamp"]

    if not isinstance(transaction_id, str) or not transaction_id.strip():
        raise ValueError("transaction_id must be a non-empty string")
    if isinstance(step, bool) or not isinstance(step, int) or step < 1:
        raise ValueError("step must be a positive integer")
    if transaction_type not in TRANSACTION_TYPES:
        raise ValueError(f"unsupported transaction type: {transaction_type!r}")
    amount = _finite_number(record["amount"], "amount", minimum=0.0)
    probability = _finite_number(
        record["fraud_probability"],
        "fraud_probability",
        minimum=0.0,
        maximum=1.0,
    )
    if isinstance(predicted_class, bool) or predicted_class not in (0, 1):
        raise ValueError("predicted_class must be 0 or 1")
    expected_risk = "high" if predicted_class == 1 else "low"
    if risk_category != expected_risk:
        raise ValueError(
            f"risk_category must be {expected_risk!r} for predicted_class={predicted_class}"
        )
    threshold = _finite_number(
        record["decision_threshold"],
        "decision_threshold",
        minimum=0.0,
        maximum=1.0,
    )
    if not isinstance(processing_timestamp, datetime):
        raise ValueError("processing_timestamp must be a datetime")
    if not isinstance(model_version, str) or not model_version.strip():
        raise ValueError("model_version must be a non-empty string")

    return (
        transaction_id,
        step,
        transaction_type,
        amount,
        probability,
        predicted_class,
        risk_category,
        threshold,
        processing_timestamp,
        model_version,
    )


def _finite_column(name: str) -> Column:
    from pyspark.sql import functions as F

    value = F.col(name)
    return (
        value.isNotNull()
        & ~F.isnan(value)
        & (value != float("inf"))
        & (value != float("-inf"))
    )


def _invalid_prediction_condition() -> Column:
    from pyspark.sql import functions as F

    return (
        F.col("transaction_id").isNull()
        | (F.length(F.trim(F.col("transaction_id"))) == 0)
        | F.col("step").isNull()
        | (F.col("step") < 1)
        | F.col("type").isNull()
        | ~F.col("type").isin(*sorted(TRANSACTION_TYPES))
        | ~_finite_column("amount")
        | (F.col("amount") < 0)
        | ~_finite_column("fraud_probability")
        | (F.col("fraud_probability") < 0)
        | (F.col("fraud_probability") > 1)
        | F.col("predicted_class").isNull()
        | ~F.col("predicted_class").isin(0, 1)
        | F.col("risk_category").isNull()
        | ~(
            ((F.col("predicted_class") == 1) & (F.col("risk_category") == "high"))
            | ((F.col("predicted_class") == 0) & (F.col("risk_category") == "low"))
        )
        | ~_finite_column("decision_threshold")
        | (F.col("decision_threshold") < 0)
        | (F.col("decision_threshold") > 1)
        | F.col("processing_timestamp").isNull()
    )


def _validate_prediction_schema(dataframe: DataFrame) -> None:
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        StringType,
        TimestampType,
    )

    expected_types = {
        "transaction_id": StringType,
        "step": IntegerType,
        "type": StringType,
        "amount": DoubleType,
        "fraud_probability": DoubleType,
        "predicted_class": IntegerType,
        "risk_category": StringType,
        "decision_threshold": DoubleType,
        "processing_timestamp": TimestampType,
    }
    missing = [column for column in PREDICTION_COLUMNS if column not in dataframe.columns]
    if missing:
        raise ValueError(f"Scored DataFrame is missing Cassandra fields: {missing}")
    for column, expected_type in expected_types.items():
        actual_type = dataframe.schema[column].dataType
        if not isinstance(actual_type, expected_type):
            raise TypeError(
                f"Scored column {column!r} must use {expected_type.__name__}; "
                f"received {type(actual_type).__name__}"
            )


def _write_partition(
    rows: Iterable[Row],
    *,
    settings: CassandraSettings,
    model_version: str,
    batch_id: int,
) -> None:
    cluster = None
    session = None
    try:
        cluster = _create_cluster(settings)
        session = cluster.connect(settings.keyspace)
        session.default_timeout = settings.request_timeout_seconds
        statement = session.prepare(
            f"INSERT INTO {_qualified_table(settings)} "
            f"({', '.join(CASSANDRA_COLUMNS)}) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        existing_timestamp_statement = session.prepare(
            f"SELECT processing_timestamp FROM {_qualified_table(settings)} "
            "WHERE transaction_id = ?"
        )
        dashboard_columns = (
            "processing_date",
            "hour_bucket",
            *CASSANDRA_COLUMNS,
        )
        dashboard_table = _validate_identifier(
            settings.dashboard_table,
            "CASSANDRA_DASHBOARD_TABLE",
        )
        alerts_table = _validate_identifier(
            settings.alerts_table,
            "CASSANDRA_ALERTS_TABLE",
        )
        dashboard_statement = session.prepare(
            f"INSERT INTO {settings.keyspace}.{dashboard_table} "
            f"({', '.join(dashboard_columns)}) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        fraud_alert_statement = session.prepare(
            f"INSERT INTO {settings.keyspace}.{alerts_table} "
            f"({', '.join(dashboard_columns)}) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        pending: list[tuple[Any, str]] = []
        canonical_timestamps: dict[str, datetime] = {}

        def finish_oldest() -> None:
            future, transaction_id = pending.pop(0)
            try:
                future.result()
            except Exception as error:
                LOGGER.exception(
                    "Cassandra write failed for batch_id=%d transaction_id=%s",
                    batch_id,
                    transaction_id,
                )
                raise RuntimeError(
                    f"Cassandra write failed for batch_id={batch_id}, "
                    f"transaction_id={transaction_id}"
                ) from error

        for row in rows:
            values = prediction_values(row, model_version)
            transaction_id = values[0]
            canonical_timestamp = canonical_timestamps.get(transaction_id)
            if canonical_timestamp is None:
                existing = session.execute(
                    existing_timestamp_statement,
                    (transaction_id,),
                ).one()
                canonical_timestamp = (
                    existing.processing_timestamp
                    if existing is not None
                    else values[8]
                )
                canonical_timestamps[transaction_id] = canonical_timestamp
            values = (*values[:8], canonical_timestamp, values[9])
            dashboard_values = (
                canonical_timestamp.date(),
                canonical_timestamp.hour,
                *values,
            )
            try:
                pending.append(
                    (session.execute_async(statement, values), transaction_id)
                )
                pending.append(
                    (
                        session.execute_async(
                            dashboard_statement,
                            dashboard_values,
                        ),
                        transaction_id,
                    )
                )
                if values[5] == 1:
                    pending.append(
                        (
                            session.execute_async(
                                fraud_alert_statement,
                                dashboard_values,
                            ),
                            transaction_id,
                        )
                    )
            except Exception as error:
                LOGGER.exception(
                    "Could not submit Cassandra write for batch_id=%d transaction_id=%s",
                    batch_id,
                    transaction_id,
                )
                raise RuntimeError(
                    f"Could not submit Cassandra write for batch_id={batch_id}, "
                    f"transaction_id={transaction_id}"
                ) from error
            if len(pending) >= MAX_IN_FLIGHT_WRITES_PER_PARTITION:
                finish_oldest()
        while pending:
            finish_oldest()
    except Exception:
        LOGGER.exception("Cassandra partition write failed for batch_id=%d", batch_id)
        raise
    finally:
        if session is not None:
            session.shutdown()
        if cluster is not None:
            cluster.shutdown()


def write_predictions(
    dataframe: DataFrame,
    *,
    batch_id: int,
    settings: CassandraSettings,
    model_version: str,
    expected_count: int | None = None,
) -> CassandraWriteResult:
    """Validate and write a scored DataFrame without collecting records."""
    if expected_count == 0 or (expected_count is None and dataframe.isEmpty()):
        LOGGER.info("Cassandra write skipped for empty batch_id=%d", batch_id)
        return CassandraWriteResult(rows_written=0, duration_seconds=0.0)
    if expected_count is not None and expected_count < 0:
        raise ValueError("expected_count must not be negative")
    if not isinstance(model_version, str) or not model_version.strip():
        raise ValueError("model_version must be a non-empty string")

    _qualified_table(settings)
    _validate_prediction_schema(dataframe)
    invalid = dataframe.filter(_invalid_prediction_condition()).select(
        "transaction_id"
    ).limit(1).first()
    if invalid is not None:
        LOGGER.error(
            "Refusing invalid Cassandra prediction in batch_id=%d transaction_id=%r",
            batch_id,
            invalid["transaction_id"],
        )
        raise ValueError(
            f"Invalid Cassandra prediction in batch_id={batch_id}, "
            f"transaction_id={invalid['transaction_id']!r}"
        )

    write_frame = dataframe.select(*PREDICTION_COLUMNS)
    started = time.perf_counter()
    try:
        write_frame.foreachPartition(
            partial(
                _write_partition,
                settings=settings,
                model_version=model_version,
                batch_id=batch_id,
            )
        )
    except Exception as error:
        LOGGER.exception("Cassandra micro-batch write failed for batch_id=%d", batch_id)
        raise RuntimeError(
            f"Cassandra micro-batch write failed for batch_id={batch_id}"
        ) from error

    duration = time.perf_counter() - started
    row_count = expected_count if expected_count is not None else write_frame.count()
    LOGGER.info(
        "Cassandra write succeeded batch_id=%d rows=%d duration_ms=%.3f",
        batch_id,
        row_count,
        duration * 1000.0,
    )
    return CassandraWriteResult(rows_written=row_count, duration_seconds=duration)
