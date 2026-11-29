"""Opt-in Kafka -> Spark/XGBoost -> Cassandra test; run on the Docker host."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import pytest


pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_PHASE5_E2E") != "1",
    reason="set RUN_PHASE5_E2E=1 with Docker, Kafka, and Cassandra available",
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MODEL_PATH = PROJECT_ROOT / "xgboost_fraud_model.json"
METADATA_PATH = PROJECT_ROOT / "model_metadata.json"


def _spark_command(checkpoint_name):
    return [
        "docker",
        "compose",
        "--profile",
        "spark",
        "run",
        "--rm",
        "--no-deps",
        "spark",
        "--master",
        "local[2]",
        "--conf",
        "spark.jars.ivy=/tmp/ivy",
        "--packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3",
        "/opt/project/spark/streaming_app.py",
        "--starting-offsets",
        "latest",
        "--checkpoint-dir",
        f"/opt/project/checkpoints/{checkpoint_name}",
        "--run-for-seconds",
        "45",
        "--max-offsets-per-trigger",
        "100",
    ]


def _start_query(checkpoint_name, output):
    process = subprocess.Popen(
        _spark_command(checkpoint_name),
        cwd=PROJECT_ROOT,
        stdout=output,
        stderr=subprocess.STDOUT,
    )
    deadline = time.monotonic() + 180
    log_path = Path(output.name)
    while time.monotonic() < deadline:
        output.flush()
        text = log_path.read_text(encoding="utf-8", errors="replace")
        if '"status": "started"' in text:
            return process
        if process.poll() is not None:
            raise AssertionError(
                f"Spark exited before starting (exit={process.returncode}):\n{text}"
            )
        time.sleep(1)
    process.terminate()
    process.wait(timeout=15)
    raise AssertionError("Spark query did not start within 180 seconds")


def _wait_for_query(process, output):
    try:
        process.wait(timeout=180)
    except subprocess.TimeoutExpired:
        process.terminate()
        process.wait(timeout=15)
        output.flush()
        raise AssertionError(
            "Spark query did not stop within 180 seconds:\n"
            + Path(output.name).read_text(encoding="utf-8", errors="replace")
        )
    output.flush()
    text = Path(output.name).read_text(encoding="utf-8", errors="replace")
    assert process.returncode == 0, text
    return text


def _event(transaction_id, transaction_type, amount, old_orig, old_dest):
    from simulator.event_schema import create_event

    return create_event(
        transaction_id,
        step=25,
        transaction_type=transaction_type,
        amount=amount,
        old_balance_orig=old_orig,
        old_balance_dest=old_dest,
    )


def _write_paysim_csv(path):
    import csv

    fields = (
        "step",
        "type",
        "amount",
        "oldbalanceOrg",
        "oldbalanceDest",
    )
    rows = (
        (25, "TRANSFER", 100000.0, 100000.0, 0.0),
        (25, "CASH_OUT", 100000.0, 100000.0, 0.0),
        (25, "PAYMENT", 20.0, 1000.0, 0.0),
    )
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.writer(output)
        writer.writerow(fields)
        writer.writerows(rows)


def _run_simulator(dataset, transaction_id_prefix):
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "simulator.transaction_simulator",
            "--dataset",
            str(dataset),
            "--transactions-per-second",
            "100000",
            "--max-transactions",
            "3",
            "--transaction-id-prefix",
            transaction_id_prefix,
        ],
        cwd=PROJECT_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    summary = json.loads(result.stdout)
    assert summary["attempted"] == 3
    assert summary["acknowledged"] == 3
    assert summary["failed"] == 0
    return summary


def _expected_scores(events):
    import numpy as np

    from spark.inference import (
        load_inference_contract,
        score_partition,
    )

    metadata = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
    feature_order = tuple(metadata["feature_order"])
    contract = load_inference_contract(MODEL_PATH, metadata, feature_order)
    ordered_categories = sorted(
        metadata["categorical_mapping"].items(),
        key=lambda item: item[1]["one_hot_index"],
    )
    worker_rows = []
    for event in events:
        prediction = event["prediction"]
        features = [
            np.float32(prediction[name])
            for name in metadata["numeric_feature_order"]
        ]
        features.extend(
            np.float32(prediction["type"] == category)
            for category, _ in ordered_categories
        )
        worker_rows.append(
            {
                "transaction_id": event["transaction_id"],
                "step": prediction["step"],
                "type": prediction["type"],
                "amount": prediction["amount"],
                **{
                    f"model_feature_{index}": value
                    for index, value in enumerate(features)
                },
            }
        )
    scores = score_partition(
        worker_rows,
        model_path=contract.model_path,
        feature_columns=tuple(
            f"model_feature_{index}" for index in range(len(feature_order))
        ),
        feature_order=contract.feature_order,
        decision_threshold=contract.decision_threshold,
        best_iteration=contract.best_iteration,
    )
    return {
        row[0]: (row[4], row[5], row[6])
        for row in scores
    }


def _publish(events):
    from confluent_kafka import Producer

    from config.settings import TOPIC

    producer = Producer(
        {
            "bootstrap.servers": "localhost:9092",
            "enable.idempotence": True,
            "acks": "all",
        }
    )
    deliveries = []
    started = time.perf_counter()
    for event in events:
        producer.produce(
            TOPIC,
            key=event["transaction_id"].encode("utf-8"),
            value=json.dumps(event, separators=(",", ":"), allow_nan=False),
            callback=lambda error, message: deliveries.append((error, message)),
        )
    pending = producer.flush(30)
    assert pending == 0
    assert len(deliveries) == len(events)
    assert all(error is None for error, _ in deliveries)
    return len(deliveries), time.perf_counter() - started


def _publish_valid(events):
    from kafka.producer import publish_events

    summary = publish_events(
        events,
        transactions_per_second=100_000,
        bootstrap_servers="localhost:9092",
    )
    assert summary.failed == 0
    assert summary.acknowledged == len(events)
    return summary.acknowledged, summary.duration_seconds


def _stored_predictions(transaction_ids):
    from config.settings import CassandraSettings

    settings = CassandraSettings.from_env()
    results = {}
    for transaction_id in transaction_ids:
        query = (
            "SELECT transaction_id, toJson(fraud_probability), "
            "toJson(predicted_class), toJson(risk_category) FROM "
            f"{settings.keyspace}.{settings.table} "
            f"WHERE transaction_id = '{transaction_id}'"
        )
        result = subprocess.run(
            [
                "docker",
                "exec",
                "paysim-cassandra",
                "cqlsh",
                "127.0.0.1",
                "9042",
                "-e",
                query,
            ],
            cwd=PROJECT_ROOT,
            check=True,
            capture_output=True,
            text=True,
        )
        data_lines = [
            line for line in result.stdout.splitlines()
            if "|" in line
            and not set(line.replace("|", "").replace("+", "").strip()) <= {"-"}
        ]
        if len(data_lines) < 2:
            results[transaction_id] = None
            continue
        values = [value.strip() for value in data_lines[1].split("|")]
        results[transaction_id] = type(
            "CqlPrediction",
            (),
            {
                "transaction_id": values[0],
                "fraud_probability": float(values[1]),
                "predicted_class": int(values[2]),
                "risk_category": json.loads(values[3]),
            },
        )()
    return results


def _batch_metrics(text):
    return [
        json.loads(line.split("BATCH_METRICS ", 1)[1])
        for line in text.splitlines()
        if "BATCH_METRICS " in line
    ]


def test_end_to_end_scoring_persistence_duplicate_and_checkpoint_resume():
    from kafka.topic_manager import ensure_topic

    subprocess.run(
        ["docker", "compose", "up", "-d", "kafka", "cassandra"],
        cwd=PROJECT_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    subprocess.run(
        ["docker", "compose", "--profile", "spark", "build", "spark"],
        cwd=PROJECT_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    ensure_topic()

    os.environ["CASSANDRA_HOST"] = "localhost"
    os.environ["CASSANDRA_PORT"] = "9042"
    os.environ["CASSANDRA_KEYSPACE"] = "fraud_detection"
    os.environ["CASSANDRA_TABLE"] = "fraud_predictions"
    prefix = f"phase5-e2e-{uuid.uuid4().hex}"
    first_events = [
        _event(f"{prefix}-0000001", "TRANSFER", 100000.0, 100000.0, 0.0),
        _event(f"{prefix}-0000002", "CASH_OUT", 100000.0, 100000.0, 0.0),
        _event(f"{prefix}-0000003", "PAYMENT", 20.0, 1000.0, 0.0),
    ]
    duplicate_event = dict(first_events[0])
    duplicate_event["prediction"] = dict(first_events[0]["prediction"])
    invalid_event = {
        "transaction_id": f"{prefix}-invalid",
        "prediction": {
            "step": 0,
            "type": "PAYMENT",
            "amount": 1.0,
            "oldBalanceOrig": 2.0,
            "oldBalanceDest": 3.0,
        },
    }
    expected = _expected_scores(first_events)
    checkpoint_name = f"phase5-e2e-{uuid.uuid4().hex}"

    with tempfile.TemporaryDirectory(prefix="phase5-e2e-") as temp_dir:
        dataset = Path(temp_dir) / "controlled-paysim.csv"
        _write_paysim_csv(dataset)
        first_log_path = Path(temp_dir) / "spark-first.log"
        with first_log_path.open("w+", encoding="utf-8") as first_log:
            process = _start_query(
                checkpoint_name,
                first_log,
            )
            simulator_summary = _run_simulator(dataset, prefix)
            duplicate_acknowledged, duplicate_duration = _publish_valid(
                [duplicate_event]
            )
            invalid_acknowledged, invalid_duration = _publish([invalid_event])
            acknowledged = (
                simulator_summary["acknowledged"]
                + duplicate_acknowledged
                + invalid_acknowledged
            )
            producer_duration = (
                simulator_summary["duration_seconds"]
                + duplicate_duration
                + invalid_duration
            )
            first_text = _wait_for_query(process, first_log)

        first_metrics = _batch_metrics(first_text)
        assert sum(item["input_rows"] for item in first_metrics) == 5, first_text
        assert sum(item["scored_rows"] for item in first_metrics) == 4, first_text
        assert sum(item["invalid_rows"] for item in first_metrics) == 1, first_text
        assert sum(item["persisted_rows"] for item in first_metrics) == 4, first_text
        assert acknowledged == 5

        first_ids = [event["transaction_id"] for event in first_events]
        stored = _stored_predictions(first_ids)
        assert all(stored[transaction_id] is not None for transaction_id in first_ids)
        for transaction_id, row in stored.items():
            probability, predicted_class, risk_category = expected[transaction_id]
            assert row.fraud_probability == pytest.approx(probability, abs=1e-7)
            assert row.predicted_class == predicted_class
            assert row.risk_category == risk_category
        assert {row.predicted_class for row in stored.values()} == {0, 1}
        assert stored[first_ids[0]].transaction_id == first_ids[0]
        assert _stored_predictions([invalid_event["transaction_id"]])[
            invalid_event["transaction_id"]
        ] is None

        resumed_event = _event(
            f"{prefix}-after-restart",
            "PAYMENT",
            125.0,
            1000.0,
            250.0,
        )
        resumed_expected = _expected_scores([resumed_event])[resumed_event["transaction_id"]]
        resumed_log_path = Path(temp_dir) / "spark-resumed.log"
        with resumed_log_path.open("w+", encoding="utf-8") as resumed_log:
            resumed_process = _start_query(checkpoint_name, resumed_log)
            resumed_acknowledged, _ = _publish_valid([resumed_event])
            resumed_text = _wait_for_query(resumed_process, resumed_log)

        resumed_metrics = _batch_metrics(resumed_text)
        assert sum(item["input_rows"] for item in resumed_metrics) == 1, resumed_text
        assert sum(item["scored_rows"] for item in resumed_metrics) == 1, resumed_text
        assert sum(item["persisted_rows"] for item in resumed_metrics) == 1, resumed_text
        assert resumed_acknowledged == 1
        resumed_row = _stored_predictions(
            [resumed_event["transaction_id"]]
        )[resumed_event["transaction_id"]]
        assert resumed_row is not None
        assert resumed_row.fraud_probability == pytest.approx(
            resumed_expected[0],
            abs=1e-7,
        )
        assert resumed_row.predicted_class == resumed_expected[1]

        checkpoint_path = PROJECT_ROOT / "checkpoints" / checkpoint_name
        if checkpoint_path.exists():
            shutil.rmtree(checkpoint_path)
        first_batch_duration_ms = sum(
            item["batch_duration_ms"] for item in first_metrics
        )
        total_scored = sum(item["scored_rows"] for item in first_metrics)
        average_inference_ms = (
            sum(
                item["average_inference_ms_per_record"] * item["scored_rows"]
                for item in first_metrics
                if item["average_inference_ms_per_record"] is not None
            )
            / total_scored
        )
        input_rows_per_second = sum(
            item["input_rows"] for item in first_metrics
        ) / max(first_batch_duration_ms / 1000, 1e-9)
        print(
            "PHASE5_E2E "
            f"published=6 simulator_published={simulator_summary['attempted']} "
            f"kafka_acknowledged={acknowledged + resumed_acknowledged} "
            "first_run_scored=4 invalid=1 first_run_persisted=4 "
            f"unique_first_run_records={len(first_ids)} checkpoint_resume=PASS "
            "duplicate_upsert=one_logical_record "
            f"producer_ack_rate={acknowledged / max(producer_duration, 1e-9):.3f}_tx/s "
            f"first_batch_processing_ms={first_batch_duration_ms:.3f} "
            f"first_batch_input_rows_per_second={input_rows_per_second:.3f} "
            f"model_inference_avg_ms_per_record={average_inference_ms:.6f} "
            f"cassandra_write_ms="
            f"{sum(item['cassandra_write_duration_ms'] for item in first_metrics):.3f}"
        )
