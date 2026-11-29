"""Decode and validate Kafka transaction rows with Spark SQL expressions."""

from __future__ import annotations

from typing import Iterable

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from simulator.event_schema import TRANSACTION_TYPES
from spark.schema import EVENT_SCHEMA


def decode_kafka_events(kafka_rows: DataFrame) -> DataFrame:
    """Cast Kafka bytes to strings and parse the producer's JSON envelope."""
    source = kafka_rows.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.from_json(
            F.col("value").cast("string"),
            EVENT_SCHEMA,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record",
            },
        ).alias("event"),
    )
    return source.select(
        "kafka_key",
        "raw_json",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        F.col("event._corrupt_record").alias("_corrupt_record"),
        F.col("event.transaction_id").alias("transaction_id"),
        F.col("event.prediction.step").alias("step"),
        F.col("event.prediction.type").alias("type"),
        F.col("event.prediction.amount").alias("amount"),
        F.col("event.prediction.oldBalanceOrig").alias("oldBalanceOrig"),
        F.col("event.prediction.oldBalanceDest").alias("oldBalanceDest"),
        (
            (F.current_timestamp().cast("double") - F.col("kafka_timestamp").cast("double"))
            * F.lit(1000)
        ).alias("processing_latency_ms"),
    )


def _is_finite_nonnegative(column_name: str) -> Column:
    value = F.col(column_name)
    return (
        value.isNotNull()
        & ~F.isnan(value)
        & (value != float("inf"))
        & (value != float("-inf"))
        & (value >= 0)
    )


def invalid_reason(
    forbidden_prediction_fields: Iterable[str] = (),
) -> Column:
    """Build the first applicable validation error, or null for a valid event."""
    forbidden_field_present = F.lit(False)
    for field in forbidden_prediction_fields:
        forbidden_field_present = forbidden_field_present | F.get_json_object(
            "raw_json", f"$.prediction.{field}"
        ).isNotNull()

    return (
        F.when(
            F.col("raw_json").isNull()
            | F.col("_corrupt_record").isNotNull(),
            F.lit("malformed_json"),
        )
        .when(
            F.col("transaction_id").isNull()
            | (F.length(F.trim(F.col("transaction_id"))) == 0),
            F.lit("missing_transaction_id"),
        )
        .when(
            F.col("kafka_key").isNull()
            | (F.col("kafka_key") != F.col("transaction_id")),
            F.lit("kafka_key_mismatch"),
        )
        .when(F.col("step").isNull() | (F.col("step") < 1), F.lit("invalid_step"))
        .when(
            F.col("type").isNull()
            | ~F.col("type").isin(*sorted(TRANSACTION_TYPES)),
            F.lit("unsupported_transaction_type"),
        )
        .when(~_is_finite_nonnegative("amount"), F.lit("invalid_amount"))
        .when(
            ~_is_finite_nonnegative("oldBalanceOrig"),
            F.lit("invalid_oldBalanceOrig"),
        )
        .when(
            ~_is_finite_nonnegative("oldBalanceDest"),
            F.lit("invalid_oldBalanceDest"),
        )
        .when(forbidden_field_present, F.lit("forbidden_prediction_field"))
    )


def split_valid_invalid(
    rows: DataFrame,
    forbidden_prediction_fields: Iterable[str] = (),
) -> tuple[DataFrame, DataFrame]:
    """Return valid and invalid rows; invalid rows retain their reason and offset."""
    annotated = rows.withColumn(
        "invalid_reason",
        invalid_reason(forbidden_prediction_fields),
    )
    return (
        annotated.filter(F.col("invalid_reason").isNull()),
        annotated.filter(F.col("invalid_reason").isNotNull()),
    )
