# Phase 5 Cassandra Integration Verification

## Environment

| Component | Verified version / configuration |
| --- | --- |
| Spark | 4.1.3 |
| Scala | 2.13.17 |
| Java in Spark container | OpenJDK 21.0.11 |
| Python in Spark container | 3.10.12 |
| Host Python | 3.14.2 |
| Cassandra | 5.0.4 |
| Cassandra Python driver | 3.29.2 |
| Spark Cassandra Connector | N/A; the Python driver is used instead |
| Kafka | 3.9.1 |

Spark 4.1.3 was kept unchanged. The Cassandra Spark Connector compatibility
information available for this implementation did not establish support for
Spark 4.1.3, so writes use the Cassandra Python driver from Spark's Python
workers instead of assuming connector compatibility or downgrading Spark.

## Implementation

- Added Cassandra 5.0.4 to Compose, exposed host port 9042, configured a
  health check and local memory settings, and mounted the named
  `cassandra_data` volume.
- Spark waits for healthy Kafka and Cassandra services. Its Cassandra schema
  initializer also performs bounded connection retries before creating the
  schema.
- Created the `fraud_detection` keyspace with `SimpleStrategy` and replication
  factor 1, and the `fraud_predictions` table with `transaction_id` as its
  primary key. This supports deterministic direct transaction lookup; it is a
  single-node local-development schema, not a production replication design.
- Stored only prediction fields: transaction ID, step, transaction type,
  amount, fraud probability, predicted class, risk category, decision
  threshold, processing timestamp, and model version. Customer identifiers,
  labels, and post-transaction balances are excluded.
- The existing scored DataFrame is written using `foreachBatch` and
  `foreachPartition`. A Spark partition creates one Cassandra session, prepares
  one insert, and limits outstanding writes to 128. Empty batches are skipped;
  invalid records are not persisted as predictions.
- Transaction IDs are deterministic source-row IDs (with an optional
  deterministic prefix for isolated tests). Cassandra primary-key upserts
  make repeated writes for the same ID one logical row. A replay may update
  `processing_timestamp`.
- Cassandra connection/schema retries are bounded. Write failures are logged
  with the batch and transaction IDs, then raised so Spark does not silently
  advance a failed micro-batch. Restart Spark with the same checkpoint after
  restoring Cassandra. Kafka delivery, Spark checkpoint progress, and
  Cassandra writes are not one atomic transaction; exactly-once delivery is
  not claimed.
- The Phase 4 model, nine-feature order, preprocessing, threshold
  `0.982893168926239`, and default checkpoint
  `checkpoints/financial-transactions` were not changed. The E2E test uses and
  removes an isolated test checkpoint, not the Phase 4 checkpoint.
- No durable dead-letter store or dashboard was added. Invalid records remain
  visible in Spark's existing invalid-record logging.

## Test results

| Test / check | Result | Actual result |
| --- | --- | --- |
| Host test suite | PASS | 40 passed, 3 skipped |
| Host skips | NOT RUN | Spark-specific host test (run in the Spark container), opt-in Kafka integration test, and opt-in Phase 5 E2E test |
| Phase 4 Spark schema/feature regressions | PASS | 4 tests passed in Spark 4.1.3 |
| Cassandra CQL integration | PASS | Schema creation, insert/lookup, duplicate upsert, fraud/normal values, numeric fields, and timestamp checks succeeded |
| Spark-to-Cassandra integration | PASS | Two records stored and queried; repeated batch remained one logical record per ID; empty batch skipped |
| Invalid prediction validation | PASS | Invalid risk/class combination was rejected and not written |
| Cassandra unavailable behavior | PASS | An intentionally unreachable endpoint logged and raised batch 103 failure; no silent success |
| Kafka → Spark → XGBoost → Cassandra E2E | PASS | 1 E2E test passed in 219.03 seconds; detailed counts below |
| Same-checkpoint resume | PASS | A new event was processed and persisted by a second Spark process using the same isolated checkpoint |
| Cassandra persistent-volume restart | PASS | A known prediction remained queryable after stopping and starting Cassandra |
| Python compilation | PASS | `compileall` completed without errors |
| Compose validation | PASS | `docker compose config -q` succeeded |
| Patch whitespace check | PASS | `git diff --check` succeeded |

The Spark-to-Cassandra integration also deliberately produced executor error
logs for the unavailable-Cassandra case. Those logs are the expected failure
under test, and the integration script verified that the failure propagated.

### Commands to reproduce

Run the host suite:

```powershell
venv\Scripts\python.exe -m pytest -q -rs
```

Run the existing Spark regressions:

```powershell
docker compose --profile spark run --rm -e RUN_SPARK_TESTS=1 spark --master "local[2]" /opt/project/tests/test_spark_streaming.py
```

Run direct Cassandra CQL integration:

```powershell
docker compose --profile spark run --rm --no-deps --entrypoint python3 spark /opt/project/tests/integration/test_cassandra_integration.py
```

Run Spark DataFrame-to-Cassandra integration (includes empty, duplicate,
invalid, and unavailable-database checks):

```powershell
docker compose --profile spark run --rm --no-deps -e RUN_SPARK_CASSANDRA_INTEGRATION=1 spark --master "local[2]" /opt/project/tests/integration/test_spark_cassandra.py
```

Run the controlled E2E and checkpoint-resume check:

```powershell
$env:RUN_PHASE5_E2E = "1"
venv\Scripts\python.exe -m pytest -q -s tests\integration\test_phase5_end_to_end.py
Remove-Item Env:RUN_PHASE5_E2E
```

The persistence check used a test record in `fraud_detection.fraud_predictions`,
then ran:

```powershell
docker compose stop cassandra
docker compose start cassandra
docker compose ps --all
docker exec paysim-cassandra cqlsh 127.0.0.1 9042 -e "SELECT transaction_id, model_version FROM fraud_detection.fraud_predictions WHERE transaction_id = 'phase5-volume-check-20261129';"
```

The query returned `phase5-volume-check-20261129` with model version
`volume-restart-check` after Cassandra became healthy.

## End-to-end results

The test generated a temporary three-row PaySim CSV and used a unique
transaction-ID prefix. It then republished one valid transaction ID, sent one
invalid event, restarted Spark with the same isolated checkpoint, and published
one new valid event.

| Measure | Observed result |
| --- | ---: |
| Total transactions published | 6 |
| Simulator-produced transactions | 3 |
| Kafka delivery acknowledgements | 6 |
| First-run input rows scored or rejected | 5 |
| First-run valid predictions scored | 4 (includes one repeated ID) |
| Invalid records | 1 |
| First-run Cassandra writes | 4 |
| First-run distinct transaction IDs stored | 3 |
| Resume-run prediction scored and stored | 1 |
| Total successful Cassandra writes across both runs | 5 |
| Total distinct E2E prediction records stored | 4 |
| Duplicate handling | One repeated ID upserted; one logical row remained |
| Probability/class parity | PASS for all first-run IDs and resumed ID |
| Risk-category parity | PASS for all first-run IDs |
| Checkpoint resume | PASS |

The three simulator IDs were generated deterministically from the controlled
CSV row sequence. The duplicate used the same original ID rather than
generating a new identifier. The invalid event was confirmed absent from the
prediction table.

## Performance measurements

These are measurements from a small functional local run, not a capacity
benchmark:

| Measure | Observed value | Scope |
| --- | ---: | --- |
| Producer acknowledgement rate | 2.367 transactions/s | Combined E2E publish operations |
| First-batch duration | 29,908.917 ms | Five input records, including the duplicate and invalid record |
| Spark input rate | 0.167 rows/s | First micro-batch |
| Model inference average | 4.132863 ms/record | First micro-batch scored records |
| Cassandra write duration | 2,435.567 ms | First micro-batch, four write attempts |
| Persisted-write rate over first-batch duration | approximately 0.134 writes/s | Four Cassandra writes / batch duration; includes the repeated ID |
| Unique-record rate over first-batch duration | approximately 0.100 records/s | Three unique IDs / batch duration |
| End-to-end latency | NOT MEASURED | No per-message publish-to-query latency instrumentation |

The Cassandra timing includes local session/write overhead and is not an
isolated steady-state database benchmark. No controlled 10 or 100
transactions/second run was performed. The configured fast simulator rate for
three test rows is not a throughput trial.

## Limitations and recovery caveats

- Cassandra uses one local node and replication factor 1. No multi-node
  replication or production fault tolerance was tested.
- Kafka, Spark checkpointing, and Cassandra writes do not form a distributed
  exactly-once transaction. Idempotent Cassandra upserts prevent duplicate
  logical rows for a repeated transaction ID, but a replay can change the
  processing timestamp.
- The writer's unavailable-Cassandra failure path was exercised directly.
  Recovery by replaying a micro-batch that actually failed mid-write, then
  restarting the streaming query, was **not run**.
- Prediction lookup is keyed by transaction ID. Efficient time-range,
  fraud-only, and dashboard queries need a separately designed table and are
  not covered by this schema.
- Local Cassandra authentication is disabled by default; no credentials are
  hardcoded.
- There is no durable dead-letter mechanism for invalid input, no dashboard,
  no production load test, and no verified throughput target.
