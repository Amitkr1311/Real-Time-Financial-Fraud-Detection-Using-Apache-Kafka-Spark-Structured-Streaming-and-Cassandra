"""Consume, validate, and transform PaySim events with Structured Streaming."""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import threading
import time
from functools import partial
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config.settings import (
    BOOTSTRAP_SERVERS,
    PROJECT_ROOT,
    TOPIC,
    CassandraSettings,
)
from spark.cassandra_writer import ensure_schema, write_predictions
from spark.inference import (
    InferenceContract,
    XGBOOST_VERSION,
    load_inference_contract,
    score_partition,
)
from spark.schema import INFERENCE_OUTPUT_SCHEMA, SPARK_VERSION
from spark.transformations import (
    FeatureContract,
    load_feature_contract,
    prepare_inference_rows,
)
from spark.validation import decode_kafka_events, split_valid_invalid


DEFAULT_CHECKPOINT = PROJECT_ROOT / "checkpoints" / "financial-transactions"
DEFAULT_METADATA = PROJECT_ROOT / "model_metadata.json"


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def _positive_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be finite and greater than zero")
    return parsed


def create_spark_session(master: str = "local[*]") -> SparkSession:
    return (
        SparkSession.builder.appName("PaySimFinancialTransactions")
        .master(master)
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.ui.enabled", "true")
        .getOrCreate()
    )


def create_kafka_stream(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    starting_offsets: str,
    max_offsets_per_trigger: int,
) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        .load()
    )


class BatchReporter:
    def __init__(
        self,
        contract: FeatureContract,
        inference_contract: InferenceContract,
        cassandra_settings: CassandraSettings,
        model_version: str,
        forbidden_prediction_fields: tuple[str, ...],
        sample_rows: int,
    ) -> None:
        self.contract = contract
        self.inference_contract = inference_contract
        self.cassandra_settings = cassandra_settings
        self.model_version = model_version
        self.forbidden_prediction_fields = forbidden_prediction_fields
        self.sample_rows = sample_rows
        self.batch_count = 0
        self.input_count = 0
        self.valid_count = 0
        self.scored_count = 0
        self.normal_count = 0
        self.fraud_count = 0
        self.invalid_count = 0
        self.persisted_count = 0
        self._lock = threading.Lock()

    def process(self, batch: DataFrame, batch_id: int) -> None:
        batch_started = time.perf_counter()
        parsed = decode_kafka_events(batch).persist()
        try:
            valid, invalid = split_valid_invalid(
                parsed,
                self.forbidden_prediction_fields,
            )
            valid_rows = valid.count()
            invalid_rows = invalid.count()
            input_rows = valid_rows + invalid_rows
            scored_rows = 0
            normal_rows = 0
            fraud_rows = 0
            persisted_rows = 0
            cassandra_write_duration_ms = 0.0
            average_inference_ms = None

            if valid_rows:
                inference_rows = prepare_inference_rows(valid, self.contract)
                feature_columns = tuple(
                    f"model_feature_{index}"
                    for index, _ in enumerate(self.inference_contract.feature_order)
                )
                worker_scorer = partial(
                    score_partition,
                    model_path=self.inference_contract.model_path,
                    feature_columns=feature_columns,
                    feature_order=self.inference_contract.feature_order,
                    decision_threshold=self.inference_contract.decision_threshold,
                    best_iteration=self.inference_contract.best_iteration,
                    high_risk_category=self.inference_contract.high_risk_category,
                    low_risk_category=self.inference_contract.low_risk_category,
                )
                scored = inference_rows.sparkSession.createDataFrame(
                    inference_rows.rdd.mapPartitions(worker_scorer),
                    schema=INFERENCE_OUTPUT_SCHEMA,
                ).persist()
                try:
                    summary = scored.agg(
                        F.count("*").alias("scored_rows"),
                        F.sum(F.when(F.col("predicted_class") == 0, 1).otherwise(0)).alias(
                            "normal_rows"
                        ),
                        F.sum(F.when(F.col("predicted_class") == 1, 1).otherwise(0)).alias(
                            "fraud_rows"
                        ),
                        F.avg("inference_duration_ms").alias("average_inference_ms"),
                    ).first()
                    scored_rows = int(summary["scored_rows"])
                    normal_rows = int(summary["normal_rows"] or 0)
                    fraud_rows = int(summary["fraud_rows"] or 0)
                    average_inference_ms = summary["average_inference_ms"]
                    if scored_rows != valid_rows:
                        raise RuntimeError(
                            f"Scored {scored_rows} of {valid_rows} valid transactions"
                        )
                    write_result = write_predictions(
                        scored,
                        batch_id=batch_id,
                        settings=self.cassandra_settings,
                        model_version=self.model_version,
                        expected_count=scored_rows,
                    )
                    persisted_rows = write_result.rows_written
                    cassandra_write_duration_ms = (
                        write_result.duration_seconds * 1000.0
                    )
                    print(
                        f"REAL-TIME FRAUD DETECTION batch={batch_id} "
                        f"persisted={persisted_rows}",
                        flush=True,
                    )
                    scored.select(
                        "transaction_id",
                        "step",
                        "type",
                        "amount",
                        "fraud_probability",
                        "predicted_class",
                        "risk_category",
                        "decision_threshold",
                        "processing_timestamp",
                        "inference_duration_ms",
                    ).show(self.sample_rows, truncate=False)
                finally:
                    scored.unpersist()

            if invalid_rows:
                print(
                    f"INVALID TRANSACTIONS batch={batch_id} count={invalid_rows}",
                    flush=True,
                )
                invalid.select(
                    "kafka_topic",
                    "kafka_partition",
                    "kafka_offset",
                    "invalid_reason",
                    "raw_json",
                ).show(self.sample_rows, truncate=False)
            else:
                print(f"INVALID TRANSACTIONS batch={batch_id} count=0", flush=True)

            latency = None
            if valid_rows:
                latency = valid.agg(F.avg("processing_latency_ms")).first()[0]
            duration_seconds = max(time.perf_counter() - batch_started, 1e-9)
            metrics = {
                "batch_id": batch_id,
                "input_rows": input_rows,
                "valid_rows": valid_rows,
                "scored_rows": scored_rows,
                "normal_predictions": normal_rows,
                "fraud_predictions": fraud_rows,
                "invalid_rows": invalid_rows,
                "persisted_rows": persisted_rows,
                "batch_duration_ms": round(duration_seconds * 1000, 3),
                "input_rows_per_second": round(input_rows / duration_seconds, 3),
                "processed_rows_per_second": round(scored_rows / duration_seconds, 3),
                "average_inference_ms_per_record": (
                    round(average_inference_ms, 6)
                    if average_inference_ms is not None
                    else None
                ),
                "inference_rows_per_second": (
                    round(1000.0 / average_inference_ms, 3)
                    if average_inference_ms is not None and average_inference_ms > 0
                    else None
                ),
                "cassandra_write_duration_ms": round(
                    cassandra_write_duration_ms,
                    3,
                ),
                "average_processing_latency_ms": (
                    round(latency, 3) if latency is not None else None
                ),
            }
            print(f"BATCH_METRICS {json.dumps(metrics, allow_nan=False)}", flush=True)
            with self._lock:
                self.batch_count += 1
                self.input_count += input_rows
                self.valid_count += valid_rows
                self.scored_count += scored_rows
                self.normal_count += normal_rows
                self.fraud_count += fraud_rows
                self.invalid_count += invalid_rows
                self.persisted_count += persisted_rows
        finally:
            parsed.unpersist()

    def totals(self) -> dict[str, int]:
        with self._lock:
            return {
                "batches": self.batch_count,
                "input_rows": self.input_count,
                "valid_rows": self.valid_count,
                "scored_rows": self.scored_count,
                "normal_predictions": self.normal_count,
                "fraud_predictions": self.fraud_count,
                "invalid_rows": self.invalid_count,
                "persisted_rows": self.persisted_count,
            }


def _progress_report(progress: dict[str, Any]) -> dict[str, Any]:
    sources = progress.get("sources", [])
    return {
        "batch_id": progress.get("batchId"),
        "num_input_rows": progress.get("numInputRows"),
        "input_rows_per_second": progress.get("inputRowsPerSecond"),
        "processed_rows_per_second": progress.get("processedRowsPerSecond"),
        "trigger_duration_ms": progress.get("durationMs", {}).get("triggerExecution"),
        "source_offsets": [
            {
                "description": source.get("description"),
                "start_offset": source.get("startOffset"),
                "end_offset": source.get("endOffset"),
            }
            for source in sources
        ],
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", BOOTSTRAP_SERVERS),
    )
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", TOPIC))
    parser.add_argument(
        "--starting-offsets",
        choices=("earliest", "latest"),
        default=os.getenv("SPARK_STARTING_OFFSETS", "latest"),
    )
    parser.add_argument(
        "--checkpoint-dir",
        type=Path,
        default=Path(os.getenv("CHECKPOINT_LOCATION", str(DEFAULT_CHECKPOINT))),
    )
    parser.add_argument(
        "--metadata",
        type=Path,
        default=Path(os.getenv("MODEL_METADATA_PATH", str(DEFAULT_METADATA))),
    )
    model_path = os.getenv("MODEL_PATH")
    parser.add_argument(
        "--model",
        type=Path,
        default=Path(model_path) if model_path else None,
    )
    parser.add_argument("--master", default=os.getenv("SPARK_MASTER", "local[*]"))
    parser.add_argument("--trigger-interval", default="1 second")
    parser.add_argument("--max-offsets-per-trigger", type=_positive_int, default=1000)
    parser.add_argument("--sample-rows", type=_positive_int, default=10)
    parser.add_argument("--run-for-seconds", type=_positive_float)
    parser.add_argument("--max-batches", type=_positive_int)
    parser.add_argument("--log-level", default="WARN")
    return parser


def run(args: argparse.Namespace) -> dict[str, int]:
    contract = load_feature_contract(args.metadata)
    with args.metadata.open("r", encoding="utf-8") as source:
        metadata = json.load(source)
    model_path = args.model or args.metadata.parent / metadata["model_file"]
    inference_contract = load_inference_contract(
        model_path,
        metadata,
        contract.feature_order,
    )
    cassandra_settings = CassandraSettings.from_env()
    ensure_schema(cassandra_settings)
    model_version = os.getenv("MODEL_VERSION") or (
        f"{metadata['model_name']}:best-iteration-{inference_contract.best_iteration}"
    )
    forbidden_fields = tuple(metadata.get("excluded_predictors", ()))

    args.checkpoint_dir.mkdir(parents=True, exist_ok=True)
    spark = create_spark_session(args.master)
    spark.sparkContext.setLogLevel(args.log_level)
    reporter = BatchReporter(
        contract,
        inference_contract,
        cassandra_settings,
        model_version,
        forbidden_fields,
        args.sample_rows,
    )
    query = None
    last_progress_batch = None
    try:
        source = create_kafka_stream(
            spark,
            args.bootstrap_servers,
            args.topic,
            args.starting_offsets,
            args.max_offsets_per_trigger,
        )
        query = (
            source.writeStream.queryName("financial-transactions")
            .outputMode("append")
            .option("checkpointLocation", str(args.checkpoint_dir))
            .trigger(processingTime=args.trigger_interval)
            .foreachBatch(reporter.process)
            .start()
        )
        readiness_deadline = time.monotonic() + 120
        while (
            query.isActive
            and query.lastProgress is None
            and time.monotonic() < readiness_deadline
        ):
            time.sleep(0.1)
        if query.lastProgress is None:
            query_error = query.exception()
            if query_error is not None:
                raise RuntimeError(
                    f"Structured Streaming query failed before initial progress: "
                    f"{query_error}"
                )
            raise RuntimeError(
                "Timed out waiting for the first Kafka progress report"
            )
        print(
            json.dumps(
                {
                    "status": "started",
                    "spark_version": SPARK_VERSION,
                    "master": args.master,
                    "topic": args.topic,
                    "bootstrap_servers": args.bootstrap_servers,
                    "starting_offsets": args.starting_offsets,
                    "checkpoint_dir": str(args.checkpoint_dir),
                    "feature_order": list(contract.feature_order),
                    "model_path": inference_contract.model_path,
                    "xgboost_version": XGBOOST_VERSION,
                    "best_iteration": inference_contract.best_iteration,
                    "decision_threshold": inference_contract.decision_threshold,
                    "model_version": model_version,
                    "cassandra_endpoint": (
                        f"{cassandra_settings.host}:{cassandra_settings.port}"
                    ),
                    "cassandra_table": (
                        f"{cassandra_settings.keyspace}.{cassandra_settings.table}"
                    ),
                    "output_mode": "append",
                    "trigger_interval": args.trigger_interval,
                }
            ),
            flush=True,
        )
        deadline = (
            time.monotonic() + args.run_for_seconds
            if args.run_for_seconds is not None
            else None
        )

        while query.isActive:
            if args.max_batches is not None and reporter.totals()["batches"] >= args.max_batches:
                break
            if deadline is not None and time.monotonic() >= deadline:
                break
            progress = query.lastProgress
            if progress is not None and progress.get("batchId") != last_progress_batch:
                print(
                    f"SPARK_PROGRESS {json.dumps(_progress_report(progress), allow_nan=False)}",
                    flush=True,
                )
                last_progress_batch = progress.get("batchId")
            time.sleep(0.25)

        while query.isActive and query.status.get("isTriggerActive", False):
            time.sleep(0.1)
        if query.isActive:
            query.stop()
        query.awaitTermination(10)
        exception = query.exception()
        if exception is not None:
            raise RuntimeError(f"Structured Streaming query failed: {exception}")
        return reporter.totals()
    finally:
        if query is not None and query.isActive:
            query.stop()
        spark.stop()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = build_parser().parse_args()
    totals = run(args)
    print(f"STREAMING_TOTALS {json.dumps(totals)}", flush=True)


if __name__ == "__main__":
    main()
