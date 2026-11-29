"""Explicit Spark schemas for the Kafka source and PaySim event envelope."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


SPARK_VERSION = "4.1.3"
KAFKA_CONNECTOR_COORDINATE = (
    f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}"
)

PREDICTION_SCHEMA = StructType(
    [
        StructField("step", IntegerType(), True),
        StructField("type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("oldBalanceOrig", DoubleType(), True),
        StructField("oldBalanceDest", DoubleType(), True),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("prediction", PREDICTION_SCHEMA, True),
        StructField(
            "archival",
            StructType(
                [
                    StructField("newBalanceOrig", DoubleType(), True),
                    StructField("newBalanceDest", DoubleType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "evaluation",
            StructType([StructField("isFraud", IntegerType(), True)]),
            True,
        ),
        StructField("_corrupt_record", StringType(), True),
    ]
)

KAFKA_SOURCE_SCHEMA = StructType(
    [
        StructField("key", StringType(), True),
        StructField("value", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", IntegerType(), True),
        StructField("offset", LongType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("timestampType", IntegerType(), True),
    ]
)

INFERENCE_OUTPUT_SCHEMA = StructType(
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
        StructField("inference_duration_ms", DoubleType(), False),
    ]
)
