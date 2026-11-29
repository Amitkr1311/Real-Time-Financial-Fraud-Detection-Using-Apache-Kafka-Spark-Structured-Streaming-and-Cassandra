import json
import os
import unittest
from datetime import datetime
from pathlib import Path

if os.environ.get("RUN_SPARK_TESTS") != "1":
    import pytest

    pytest.skip(
        "run Spark tests through the Spark container (see README)",
        allow_module_level=True,
    )

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark.transformations import (
    engineer_features,
    load_feature_contract,
    prepare_inference_rows,
)
from spark.validation import decode_kafka_events, split_valid_invalid


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SOURCE_SCHEMA = StructType(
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


class SparkStreamingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("PaySimSparkUnitTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.contract = load_feature_contract(PROJECT_ROOT / "model_metadata.json")
        with (PROJECT_ROOT / "model_metadata.json").open("r", encoding="utf-8") as source:
            cls.metadata = json.load(source)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def _source(self, events):
        timestamp = datetime.now()
        return self.spark.createDataFrame(
            [
                (
                    event.get("key"),
                    event["value"],
                    "financial-transactions",
                    1,
                    index,
                    timestamp,
                    1,
                )
                for index, event in enumerate(events)
            ],
            schema=SOURCE_SCHEMA,
        )

    @staticmethod
    def _event(transaction_id, transaction_type="CASH_OUT"):
        payload = {
            "transaction_id": transaction_id,
            "prediction": {
                "step": 1,
                "type": transaction_type,
                "amount": 229133.94,
                "oldBalanceOrig": 15325.0,
                "oldBalanceDest": 5083.0,
            },
            "archival": {"newBalanceOrig": 0.0, "newBalanceDest": 234216.94},
            "evaluation": {"isFraud": 0},
        }
        return {"key": transaction_id, "value": json.dumps(payload)}

    def test_decodes_json_and_preserves_kafka_metadata(self):
        decoded = decode_kafka_events(self._source([self._event("tx-1")]))
        row = decoded.first()

        self.assertEqual(row.transaction_id, "tx-1")
        self.assertEqual(row.kafka_topic, "financial-transactions")
        self.assertEqual(row.kafka_partition, 1)
        self.assertEqual(row.kafka_offset, 0)
        self.assertIsNotNone(row.kafka_timestamp)

    def test_valid_invalid_and_forbidden_model_fields_are_separated(self):
        valid = self._event("tx-valid")
        malformed = {"key": "bad-json", "value": "{"}
        incomplete = {
            "key": "tx-incomplete",
            "value": json.dumps(
                {
                    "transaction_id": "tx-incomplete",
                    "prediction": {"step": 1, "type": "PAYMENT"},
                }
            ),
        }
        leaked = self._event("tx-leaked")
        leaked_json = json.loads(leaked["value"])
        leaked_json["prediction"]["isFraud"] = 1
        leaked["value"] = json.dumps(leaked_json)

        decoded = decode_kafka_events(self._source([valid, malformed, incomplete, leaked]))
        accepted, rejected = split_valid_invalid(
            decoded,
            self.metadata["excluded_predictors"],
        )

        self.assertEqual(
            [row.transaction_id for row in accepted.collect()],
            ["tx-valid"],
        )
        reasons = {row.invalid_reason for row in rejected.select("invalid_reason").collect()}
        self.assertEqual(
            reasons,
            {"malformed_json", "invalid_amount", "forbidden_prediction_field"},
        )
        self.assertEqual(rejected.count(), 3)

    def test_feature_order_values_and_unknown_category_behavior(self):
        rows = self.spark.createDataFrame(
            [
                (1, "CASH_OUT", 10.0, 20.0, 30.0),
                (2, "UNSEEN", 11.0, 21.0, 31.0),
            ],
            [
                "step",
                "type",
                "amount",
                "oldBalanceOrig",
                "oldBalanceDest",
            ],
        )

        features = engineer_features(rows, self.contract).collect()

        self.assertEqual(
            [field.name for field in engineer_features(rows, self.contract).schema.fields],
            self.metadata["feature_order"],
        )
        self.assertEqual(features[0]["step"], 1)
        self.assertEqual(features[0]["type_CASH_OUT"], 1)
        self.assertEqual(
            sum(features[1][name] for name in self.metadata["feature_order"][4:]),
            0,
        )
        self.assertNotIn("isFraud", self.metadata["feature_order"])
        self.assertNotIn("newBalanceOrig", self.metadata["feature_order"])

    def test_scoring_rows_exclude_labels_and_archival_values(self):
        decoded = decode_kafka_events(self._source([self._event("tx-isolated")]))
        valid, invalid = split_valid_invalid(
            decoded,
            self.metadata["excluded_predictors"],
        )
        scoring_rows = prepare_inference_rows(valid, self.contract)

        self.assertEqual(invalid.count(), 0)
        self.assertEqual(
            scoring_rows.columns,
            [
                "transaction_id",
                "step",
                "type",
                "amount",
                *[
                    f"model_feature_{index}"
                    for index, _ in enumerate(self.metadata["feature_order"])
                ],
            ],
        )
        self.assertNotIn("isFraud", scoring_rows.columns)
        self.assertNotIn("newBalanceOrig", scoring_rows.columns)
        self.assertNotIn("newBalanceDest", scoring_rows.columns)


if __name__ == "__main__":
    unittest.main()
