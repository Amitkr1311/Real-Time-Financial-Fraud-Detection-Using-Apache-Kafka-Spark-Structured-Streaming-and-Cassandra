"""Run with spark-submit inside Compose and RUN_SPARK_CASSANDRA_INTEGRATION=1."""

from __future__ import annotations

import os
import uuid
from dataclasses import replace
from datetime import datetime

from config.settings import CassandraSettings
from spark.cassandra_writer import (
    _create_cluster,
    _validate_prediction_schema,
    ensure_schema,
    write_predictions,
)


def main() -> None:
    if os.environ.get("RUN_SPARK_CASSANDRA_INTEGRATION") != "1":
        raise RuntimeError(
            "Set RUN_SPARK_CASSANDRA_INTEGRATION=1 to run this integration check"
        )

    from pyspark.sql import SparkSession
    from pyspark.sql.types import (
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    settings = replace(
        CassandraSettings.from_env(),
        keyspace=os.environ.get(
            "CASSANDRA_TEST_KEYSPACE",
            "fraud_detection_spark_test",
        ),
    )
    ensure_schema(settings)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("SparkCassandraIntegration")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        timestamp = datetime(2026, 3, 4, 5, 6, 7)
        prefix = f"spark-cassandra-{uuid.uuid4().hex}"
        ids = [f"{prefix}-fraud", f"{prefix}-normal"]
        schema = StructType(
            [
                StructField("transaction_id", StringType(), False),
                StructField("step", IntegerType(), False),
                StructField("type", StringType(), False),
                StructField("amount", DoubleType(), False),
                StructField("fraud_probability", DoubleType(), False),
                StructField("predicted_class", IntegerType(), False),
                StructField("risk_category", StringType(), False),
                StructField("decision_threshold", DoubleType(), False),
                StructField("processing_timestamp", TimestampType(), False),
            ]
        )
        values = [
            (
                ids[0],
                21,
                "TRANSFER",
                150000.25,
                0.993,
                1,
                "high",
                0.982893168926239,
                timestamp,
            ),
            (
                ids[1],
                22,
                "PAYMENT",
                22.75,
                0.125,
                0,
                "low",
                0.982893168926239,
                timestamp,
            ),
        ]
        frame = spark.createDataFrame(values, schema)
        _validate_prediction_schema(frame)
        wrong_schema = StructType(
            [
                StructField(
                    field.name,
                    StringType() if field.name == "amount" else field.dataType,
                    field.nullable,
                )
                for field in schema.fields
            ]
        )
        wrong_values = [
            tuple(
                str(value) if index == 3 else value
                for index, value in enumerate(row)
            )
            for row in values
        ]
        try:
            _validate_prediction_schema(
                spark.createDataFrame(wrong_values, wrong_schema)
            )
        except TypeError as error:
            assert "amount" in str(error)
        else:
            raise AssertionError("Mismatched Spark column type was not rejected")
        empty_result = write_predictions(
            spark.createDataFrame([], schema),
            batch_id=100,
            settings=settings,
            model_version="spark-integration-model",
            expected_count=0,
        )
        assert empty_result.rows_written == 0

        first_result = write_predictions(
            frame,
            batch_id=101,
            settings=settings,
            model_version="spark-integration-model",
            expected_count=2,
        )
        retry_result = write_predictions(
            frame,
            batch_id=101,
            settings=settings,
            model_version="spark-integration-model",
            expected_count=2,
        )
        assert first_result.rows_written == retry_result.rows_written == 2

        bad_values = [list(row) for row in values]
        bad_values[0][6] = "low"
        invalid_frame = spark.createDataFrame(bad_values, schema)
        try:
            write_predictions(
                invalid_frame,
                batch_id=102,
                settings=settings,
                model_version="spark-integration-model",
                expected_count=2,
            )
        except ValueError as error:
            assert "Invalid Cassandra prediction" in str(error)
        else:
            raise AssertionError("Invalid prediction data was not rejected")

        cluster = _create_cluster(settings)
        session = cluster.connect(settings.keyspace)
        try:
            query = (
                "SELECT transaction_id, step, amount, fraud_probability, "
                "predicted_class, risk_category, decision_threshold, "
                "processing_timestamp, model_version FROM "
                f"{settings.table} WHERE transaction_id = %s"
            )
            for expected in values:
                row = session.execute(query, (expected[0],)).one()
                assert row is not None
                assert row.transaction_id == expected[0]
                assert row.step == expected[1]
                assert row.amount == expected[3]
                assert row.fraud_probability == expected[4]
                assert row.predicted_class == expected[5]
                assert row.risk_category == expected[6]
                assert row.decision_threshold == expected[7]
                assert row.processing_timestamp == expected[8]
                assert row.model_version == "spark-integration-model"
            print(
                "SPARK_CASSANDRA_INTEGRATION "
                f"stored={len(ids)} duplicate_upsert=one_logical_row empty_batch=skipped"
            )
        finally:
            session.shutdown()
            cluster.shutdown()

        unavailable = replace(
            settings,
            host="127.0.0.1",
            port=1,
            connect_timeout_seconds=1.0,
            connect_retries=1,
            retry_delay_seconds=0.0,
        )
        try:
            write_predictions(
                frame,
                batch_id=103,
                settings=unavailable,
                model_version="spark-integration-model",
                expected_count=2,
            )
        except RuntimeError as error:
            assert "batch_id=103" in str(error)
            print("SPARK_CASSANDRA_UNAVAILABLE failed_batch_visible=PASS")
        else:
            raise AssertionError("A write to unavailable Cassandra did not fail visibly")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
