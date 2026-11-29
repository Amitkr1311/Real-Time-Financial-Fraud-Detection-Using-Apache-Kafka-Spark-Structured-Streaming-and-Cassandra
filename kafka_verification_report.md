# Phase 2 Kafka verification report

## Current environment and execution record

| Check | Result | Evidence / limitation |
| --- | --- | --- |
| PaySim schema and full-file chronological scan | PASS | Scanned 6,362,620 rows; required prediction columns are present; steps are nondecreasing from 1 to 743. |
| Docker CLI and Compose installed | PASS | Docker 29.1.3 and Compose 2.40.3 are installed. |
| Compose configuration validation | PASS | `docker compose config -q` completed successfully. |
| Docker broker engine reachable | NOT RUN | Docker Desktop's Linux engine named pipe is unavailable in this session. Kafka could not be started. |
| Automated unit tests | PASS | `python -m pytest -q -rs`: 17 passed, 1 skipped. The skip is the opt-in Kafka integration test. |
| Real CSV simulator preflight and sample | PASS | Simulator validated the full CSV, then emitted the first three prediction-only records with nondecreasing step values. |
| Kafka connectivity/topic/publish/consume | NOT RUN | Requires the Docker engine and a running broker. The integration test was skipped, not passed. |
| Schema, prediction isolation, simulator ordering, filter and rate tests | PASS | Covered by the executed unit tests. Rate pacing checks target settings of 100, 500, and 1,000 tx/s with a deterministic clock; these are not broker throughput measurements. |
| Consumer restart/offset behavior | NOT RUN | Offset semantics are documented; no live broker/group restart was performed. |
| Broker-backed throughput at 100/500/1,000 tx/s | NOT MEASURED | No broker was available; no producer throughput is claimed. |

## Requested test matrix

| Test | Result | Notes |
| --- | --- | --- |
| 1. Kafka connectivity | NOT RUN | Broker was unavailable. |
| 2. Topic existence and partition count | NOT RUN | Compose parses, but no broker/topic metadata was accessible. |
| 3. Kafka delivery acknowledgements | NOT RUN | Unit test exercises callback accounting with a fake producer only. |
| 4. Kafka consumption and JSON decode | NOT RUN | The opt-in broker integration test was skipped. |
| 5. Schema, numeric fields and transaction types | PASS | Schema and invalid-value unit tests executed. |
| 6. Nondecreasing step order | PASS | Full CSV scan plus sorted/tied/unsorted unit cases. |
| 7. Prediction-time isolation | PASS | Model projection contains only Model B's five raw features. |
| 8. Publishing-rate control | PASS | Deterministic pacing test covers 100, 500 and 1,000 tx/s; actual Kafka rate was not measured. |
| 9. Published/consumed message integrity | NOT RUN | Fake-producer serialization/count checks passed; no broker round trip was possible. |
| 10. Consumer restart/offset behavior | NOT RUN | Documented from the configured consumer group/commit behavior, not empirically tested. |
| 11. Error handling | PARTIAL | Invalid records, missing topic, and simulated delivery failures are unit tested; broker outage was not tested. |

## What this implementation verifies

The local test suite covers event schema and model-input isolation, chronological
sorting and stable ties (including unsorted CSV input), step/type/maximum
filters, deterministic IDs, invalid-record rejection, producer serialization
and callback accounting with a fake producer, and rate pacing.
`tests/test_kafka.py` is an opt-in broker integration test: it checks topic
metadata, publishes uniquely keyed JSON events, waits for delivery callbacks,
and consumes/validates the same transaction IDs.

Run unit checks with `python -m pytest -q`. After Docker is running, create the
topic with `python -m kafka.topic_manager` and run the integration test with
`RUN_KAFKA_INTEGRATION=1`.

## Performance measurement method

The simulator reports attempts, broker delivery acknowledgements, failures,
pending messages, send-and-flush duration, configured rate, replay-speed
multiplier, and acknowledged producer-side messages per second. This duration
includes producer pacing and source iteration during replay, but not the full
CSV preflight. It does not measure
Spark processing, model inference, Kafka-to-consumer latency, or end-to-end
fraud detection throughput.

When a broker is available, run separate bounded trials (use fresh IDs only if
publishing sample data) at `--transactions-per-second 100`, `500`, and `1000`.
Record the final summary JSON for each run here. These are experimental target
rates, not performance guarantees. Results depend on the laptop, Docker,
storage, Kafka configuration, and message size.

## Consumer restart behavior

Kafka stores offsets per consumer group and partition. On restart with the same
group, committed offsets are resumed; a new group starts from `--offset
earliest` or `latest`. `auto.offset.reset` does not rewind an existing group's
committed offset. This sample consumer commits after it finishes its bounded
read. It is a test tool, not a fully managed production consumer, and
three-partition reads do not imply a globally ordered cross-partition stream.
