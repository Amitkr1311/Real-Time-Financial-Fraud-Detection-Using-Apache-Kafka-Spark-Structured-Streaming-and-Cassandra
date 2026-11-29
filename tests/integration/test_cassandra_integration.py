"""Run with the Cassandra driver in the Spark image and Cassandra available."""

import math
import os
import uuid
from dataclasses import replace
from datetime import datetime

from config.settings import CassandraSettings
from spark.cassandra_writer import CASSANDRA_COLUMNS, _create_cluster, ensure_schema


def main() -> None:
    settings = replace(
        CassandraSettings.from_env(),
        keyspace=os.environ.get(
            "CASSANDRA_TEST_KEYSPACE",
            "fraud_detection_integration",
        ),
    )
    ensure_schema(settings)
    cluster = _create_cluster(settings)
    session = cluster.connect(settings.keyspace)
    try:
        insert = session.prepare(
            f"INSERT INTO {settings.keyspace}.{settings.table} "
            f"({', '.join(CASSANDRA_COLUMNS)}) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        transaction_ids = [
            f"cassandra-integration-{uuid.uuid4().hex}-fraud",
            f"cassandra-integration-{uuid.uuid4().hex}-normal",
        ]
        timestamp = datetime(2026, 2, 3, 4, 5, 6)
        records = [
            (
                transaction_ids[0],
                17,
                "TRANSFER",
                49999.125,
                0.998,
                1,
                "high",
                0.982893168926239,
                timestamp,
                "integration-model",
            ),
            (
                transaction_ids[1],
                18,
                "PAYMENT",
                15.5,
                0.03125,
                0,
                "low",
                0.982893168926239,
                timestamp,
                "integration-model",
            ),
        ]

        session.execute(insert, records[0])
        session.execute(insert, records[0])
        session.execute(insert, records[1])

        query = (
            "SELECT transaction_id, step, transaction_type, amount, "
            "fraud_probability, predicted_class, risk_category, "
            "decision_threshold, processing_timestamp, model_version "
            f"FROM {settings.table} WHERE transaction_id = %s"
        )
        for expected in records:
            found = list(session.execute(query, (expected[0],)))
            assert len(found) == 1
            row = found[0]
            assert row.transaction_id == expected[0]
            assert row.step == expected[1]
            assert math.isclose(row.amount, expected[3], abs_tol=1e-12)
            assert math.isclose(
                row.fraud_probability,
                expected[4],
                abs_tol=1e-12,
            )
            assert row.predicted_class == expected[5]
            assert row.risk_category == expected[6]
            assert math.isclose(
                row.decision_threshold,
                expected[7],
                abs_tol=1e-12,
            )
            assert row.processing_timestamp == expected[8]
            assert row.model_version == expected[9]
        print(
            "CASSANDRA_INTEGRATION "
            "schema=PASS insert_lookup=PASS duplicate_upsert=PASS "
            "fraud_and_normal=PASS numeric_timestamp=PASS"
        )
    finally:
        session.shutdown()
        cluster.shutdown()


if __name__ == "__main__":
    main()
