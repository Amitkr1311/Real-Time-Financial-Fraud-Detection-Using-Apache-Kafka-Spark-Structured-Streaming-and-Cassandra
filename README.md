# PaySim real-time fraud detection pipeline

This project replays the supplied synthetic PaySim CSV into Kafka and consumes
it with Apache Spark Structured Streaming. The current pipeline validates and
cleans transaction events, creates the Model B features, and scores them with
the existing XGBoost model, then stores scored predictions in Apache
Cassandra. It does not retrain or modify that model.

## Architecture

```text
paysim.csv -> Python simulator -> Kafka -> financial-transactions
                                            -> Spark Structured Streaming
                                            -> validation and Model B features
                                            -> XGBoost fraud probability/class
                                            -> Cassandra prediction records
                                            -> batch metrics and sample output
```

- **Broker**: the Kafka server that accepts and stores events.
- **Producer**: the Python process that publishes JSON messages.
- **Topic**: a named stream, here `financial-transactions`.
- **Partition**: an ordered shard of a topic. This demo uses three partitions
  and replication factor one. Three partitions are not three brokers and do
  not provide multi-broker fault tolerance. Kafka ordering is guaranteed
  within a partition, not across all three partitions.
- **Offset**: a message's position in one partition.
- **Consumer group**: consumers sharing a group divide partitions and maintain
  committed offsets. A consumer restarting with the same group resumes after
  its committed offsets. `earliest`/`latest` applies only when that group has
  no committed offset for a partition.

`confluent-kafka` is used because it wraps the high-performance librdkafka
client and provides delivery callbacks, producer queue handling, and Kafka
administration APIs in one package.

## Event and prediction isolation

Each message has this shape:

```json
{
  "transaction_id": "paysim-0000001",
  "prediction": {
    "step": 1,
    "type": "PAYMENT",
    "amount": 9839.64,
    "oldBalanceOrig": 170136.0,
    "oldBalanceDest": 0.0
  }
}
```

Only `prediction` is passed to the existing model inference function; it
contains exactly the five approved Model B inputs. Customer IDs are never
published. If explicitly enabled, post-transaction balances are kept in an
`archival` object and `isFraud` is kept in an `evaluation` object. Both are off
by default and must never be merged into prediction input. The consumer prints
only the prediction payload.

The dataset does not have a transaction ID, so a stable ID is generated from
the original CSV row number. Rows are never shuffled. Before replay, the
simulator validates every row and checks chronological order. If a CSV is
unsorted, it uses a disk-backed chunk sort, with source row number as a stable
tie-breaker. This avoids holding the 6.36-million-row dataset in memory.

## Requirements and installation

- Python 3.10 or later
- Docker Desktop with Docker Compose

From the project directory:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

The existing `paysim.csv`, model, metadata, notebooks, and reports are left in
the project root; the model artifacts are not used by this ingestion phase.

## Start Kafka and create the topic

Start the single-node KRaft broker:

```powershell
docker compose up -d
docker compose ps
```

Create and verify the topic (three partitions, replication factor one):

```powershell
python -m kafka.topic_manager
```

The broker advertises `localhost:9092` for Python programs running on the host.
It also advertises `kafka:29092` for the Spark container on the Compose network.
The topic manager can override the default with `--bootstrap-servers` and
`--partitions`.

## Run the simulator

Replay the first 1,000 transactions at 100 transactions/second:

```powershell
python -m simulator.transaction_simulator --dataset .\paysim.csv --transactions-per-second 100 --max-transactions 1000
```

Useful options:

| Option | Default | Description |
| --- | --- | --- |
| `--dataset` | `.\paysim.csv` | PaySim CSV file path |
| `--transactions-per-second` | 100 | Maximum base publishing rate |
| `--max-transactions` | unlimited | Stop after this many matching transactions |
| `--start-step` | 1 | Ignore earlier simulation steps |
| `--types` | all | Comma-separated types, e.g. `TRANSFER,CASH_OUT` |
| `--transaction-id-prefix` | `paysim` | Prefix deterministic source-row IDs, useful for isolated test runs |
| `--replay-speed` | 1 | Multiply the configured rate; 2 means twice as fast |
| `--include-archival` | off | Include available new balances under `archival` |
| `--include-evaluation-label` | off | Include `isFraud` under `evaluation` only |

The rate is paced; it is not a throughput guarantee. CSV preflight reads the
full input before the first publish so malformed late rows cannot result in a
partially replayed file. A per-record delivery callback records acknowledgements
and failures. The final JSON summary reports
attempted, acknowledged, failed and pending messages, publishing duration, and
actual producer-side rate. An unavailable broker/topic or invalid CSV row
raises a visible error; delivery failures are reported rather than silently
discarded.

## Consume and verify

Use a fresh group ID to read available test messages from the beginning:

```powershell
python -m kafka.consumer --group-id paysim-demo --offset earliest --max-messages 10
```

To observe only messages arriving after the consumer starts:

```powershell
python -m kafka.consumer --group-id paysim-live --offset latest --max-messages 10
```

The default consumer gets a unique group ID each run. Specify a stable
`--group-id` to inspect restart/offset behavior. A committed offset takes
precedence over `--offset` on subsequent runs. Use a new group when you want to
replay old records. This consumer is for verification only.

## Tests

```powershell
python -m pytest -q
```

Unit tests cover event validation/isolation, invalid input handling, stable
chronological ordering, filters, deterministic IDs, and rate pacing. With the
broker running and the topic created, run the Kafka publish/consume integration
test:

```powershell
$env:RUN_KAFKA_INTEGRATION = "1"
python -m pytest -q tests\test_kafka.py
Remove-Item Env:RUN_KAFKA_INTEGRATION
```

The integration test publishes unique sample IDs and verifies delivery
acknowledgements, JSON decoding, and received IDs.

## Phase 3: Spark Structured Streaming

### Versions and execution mode

The Spark service builds a small custom image based on `apache/spark:4.1.3`.
The base image contains Java 21.0.11, Scala 2.13.17, and Python 3.10.12. The
development host has Python 3.14.2 but no Java installation, so the documented
path runs Spark in a container rather than requiring a host JDK. Spark 4.1.3
supports Java 17/21 and Python 3.10+. The Kafka connector is
`org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3`, matching Spark 4.1.3 and
its Scala 2.13 build. The saved model JSON reports XGBoost version 3.4.1.
The Spark image uses XGBoost 3.2.0, which supports the image's Python 3.10;
model loading and probability parity are verified against the standalone
inference path. The model's early-stopping iteration is read from the saved
model and checked against metadata. The Windows host cannot import this
PySpark build because its Python runtime lacks `socketserver.UnixStreamServer`,
so run Spark through Compose rather than directly on the host.
Compose passes the connector coordinate to `spark-submit --packages`; Spark
downloads it on the first run into a writable temporary Ivy cache.

The Phase 4 runtime uses Spark 4.1.3 rather than the Spark 4.1.0 runtime used
for the original Phase 3 verification. The live inference run exposed a Kafka
source progress-reporting `NullPointerException` in the earlier runtime; the
upstream fix is included in Spark 4.1.3.

Spark runs with `local[*]`: Spark tasks use available CPU cores on this one
machine. This is useful for learning and measuring a laptop pipeline, but it
does not demonstrate a multi-node Spark cluster or distributed fault
tolerance.

### Data format and processing

The Spark schema follows the producer's actual nested event format, rather
than the flattened example in the project brief:

```json
{
  "transaction_id": "paysim-0000002",
  "prediction": {
    "step": 1,
    "type": "PAYMENT",
    "amount": 1864.28,
    "oldBalanceOrig": 21249.0,
    "oldBalanceDest": 0.0
  }
}
```

Kafka key/value bytes are cast to strings. `from_json` uses an explicit schema
and keeps Kafka topic, partition, offset, timestamp, and key alongside the
event. Malformed JSON and incomplete/invalid records are counted and shown with their
reason. Valid transactions are scored and printed as prediction records. The
`foreachBatch` reporter handles valid predictions and invalid-record counts
from one Kafka source query. Console output is a demonstration sink, not
durable storage.

The feature contract is loaded from `model_metadata.json`. Numeric columns
and one-hot columns are emitted in its exact `feature_order`. The model
training notebook casts all nine features to `float32`; inference makes the
same conversion before constructing XGBoost's `DMatrix`. An unknown category
maps to an all-zero one-hot vector in preprocessing, though event validation
rejects unrecognized transaction types before scoring.

## Phase 4: XGBoost streaming inference

The Spark driver validates and loads the native JSON model before starting the
query. Each Python worker caches one native XGBoost `Booster` and scores
bounded batches (up to 256 records) from its assigned partition. The
application does not collect the streaming batch to the driver and does not
deserialize the model for every transaction.

`model_metadata.json` supplies the exact feature names/order, threshold
(`0.982893168926239`), risk labels, and early-stopping iteration. The notebook's
standalone `XGBClassifier.predict_proba` uses the saved best iteration after
early stopping, so the worker uses the same range `0..best_iteration` rather
than every tree stored in the model. The nine feature values alone enter the
model. `isFraud`, `isFlaggedFraud`, identifiers, and post-transaction balances
are excluded; an optional `evaluation.isFraud` field is not read by the
inference projection.

Each scored record includes its transaction ID, display fields, fraud
probability, threshold-based class, `high`/`low` risk category,
`decision_threshold`, processing timestamp, and measured model inference time.
Invalid input records are reported separately. A model or scoring exception
is logged with the affected transaction IDs and fails the current Spark
micro-batch; it is not replaced with a fabricated probability. Since the sink
is Cassandra, successful predictions remain available after service restarts.
Invalid input remains separately logged; this phase does not provide a durable
dead-letter store.

The output class is `1` when the probability is greater than or equal to the
saved threshold and `0` otherwise. The `high`/`low` labels are threshold-based
operational categories, not separate calibrated probability bands.

## Phase 4 verification results

The final Spark 4.1.3 live demonstration scored five Kafka events: 2 normal,
3 fraud, and 0 invalid. The producer received five delivery acknowledgements
with no failures. The model probability matched standalone inference for the
same transaction (`0.228253096`). A detailed report, including runtime versions,
test status, performance measurements, and limitations, is in
[inference_verification_report.md](./inference_verification_report.md).

The five-event demo is not a production benchmark. No controlled 100, 500, or
1,000 transactions/second trials were performed. The checkpoint restart check also passed: a resumed query using the same
checkpoint scored one newly published event and did not replay the earlier
five-event batch.

### Start Spark

The Kafka Compose configuration has separate listeners for host programs and
other Compose services. Applying the updated Compose file may recreate the
Kafka container; its named `kafka_data` volume is retained. Start Kafka and
ensure the topic exists:

```powershell
docker compose up -d kafka
python -m kafka.topic_manager
```

For the first run, leave `SPARK_STARTING_OFFSETS` unset to start at `latest`.
Set it to `earliest` before starting a fresh checkpoint if you want to process
the topic's existing backlog:

```powershell
$env:SPARK_STARTING_OFFSETS = "earliest"
```

Start the continuous Spark query:

```powershell
docker compose --profile spark up -d --build spark
docker compose logs -f spark
```

The query defaults to the latest offsets on its first start and a one-second
micro-batch trigger. Start the Python simulator in another terminal to produce
new events:

```powershell
python -m simulator.transaction_simulator --dataset .\paysim.csv --transactions-per-second 100 --max-transactions 1000
```

Stop it with `docker compose stop spark`; restart it with
`docker compose --profile spark up -d spark`.
When running `docker compose --profile spark up spark` in the foreground,
Ctrl+C stops the Spark service.

To run Spark's focused schema/feature tests in local mode:

```powershell
docker compose --profile spark run --rm -e RUN_SPARK_TESTS=1 spark --master "local[2]" /opt/project/tests/test_spark_streaming.py
```

Run the host-side model contract, inference parity, cache, threshold, and
evaluation-label isolation tests with:

```powershell
python -m pytest -q tests\test_xgboost_inference.py
```

For a bounded ingestion demonstration, run the app with a time limit and a
fresh checkpoint path:

```powershell
docker compose --profile spark run --rm spark --master "local[2]" --conf spark.jars.ivy=/tmp/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 /opt/project/spark/streaming_app.py --starting-offsets earliest --run-for-seconds 30 --checkpoint-dir /opt/project/checkpoints/phase3-smoke
```

The app's default checkpoint is `checkpoints/financial-transactions/`, which
is ignored by Git. A checkpoint records query progress and Kafka offsets so a
restart with the same checkpoint can continue from its committed progress.
Keep that path stable when resuming the same query. Changing query structure,
source, or schema may make an old checkpoint incompatible; use a new checkpoint
directory for an intentional reset. `startingOffsets` applies only to a new
checkpoint, not to an existing query's stored offsets.

The Structured Streaming API represents the stream as a DataFrame and
incrementally executes relational operations in micro-batches. The older
Spark Streaming API uses DStreams/RDDs and is not used here. The query uses
append output mode because each Kafka event is an independent new row.

Spark progress logs include input and processed rows/second, trigger duration,
and Kafka start/end offsets. Per-batch summaries include accepted/invalid
counts, processing duration, accepted rows/second, and approximate processing
latency (time from Kafka's record timestamp to the batch processing time).
These measurements are local and are not end-to-end fraud detection latency.

Kafka source offsets are tracked in Spark's checkpoint, not committed through
the Kafka consumer group API. Cassandra persists predictions with deterministic
transaction IDs as primary keys; see the Phase 5 section for the write,
checkpoint, and recovery guarantees.

## Phase 5: Cassandra prediction storage

### Storage design and compatibility

Spark keeps the Phase 4 runtime unchanged: Spark 4.1.3, Scala 2.13.17,
Java 21.0.11, and Python 3.10.12 inside the Spark image. The Apache Cassandra
Spark Connector compatibility table currently lists Spark only through 3.5,
so this project uses the Cassandra Python driver 3.29.2 instead of assuming
connector compatibility or downgrading Spark.

The Spark app retains the deterministic simulator `transaction_id` as the
Cassandra table's sole primary key. The `fraud_detection` keyspace uses
`SimpleStrategy` with replication factor one for local development only. The
`fraud_predictions` table contains transaction ID, step, transaction type,
amount, fraud probability, predicted class, risk category, decision
threshold, processing timestamp, and model version. It deliberately excludes
customer IDs, evaluation labels, and post-transaction balances. The CQL schema
is in [cassandra/schema.cql](./cassandra/schema.cql); `CREATE ... IF NOT EXISTS`
statements are applied by the Spark application before its streaming query
starts.

The primary key supports a direct transaction lookup:

```sql
SELECT transaction_id, step, transaction_type, amount, fraud_probability,
       predicted_class, risk_category, decision_threshold,
       processing_timestamp, model_version
FROM fraud_detection.fraud_predictions
WHERE transaction_id = 'paysim-0000001';
```

Inspect the returned `predicted_class` (`1` is fraud) and `risk_category`
(`high`/`low`). This primary-key-oriented table does not support efficient
arbitrary fraud searches or global counts. Do not use `ALLOW FILTERING` as a
dashboard query pattern. A future fraud-list or time-range view needs an
explicitly designed table and partition key.

### Start, inspect, query, and preserve Cassandra

Copy [`.env.example`](./.env.example) to `.env` if you want to adjust the
documented defaults, then start the broker and database:

```powershell
docker compose up -d kafka cassandra
docker compose ps --all
docker compose logs --tail 100 cassandra
```

Compose reports Cassandra as healthy only after `cqlsh` can query
`system.local`. The service is `cassandra` on the Compose network and host
port `9042`; Spark connects to `cassandra:9042`, while host tools use
`localhost:9042`. Readiness is retried at application startup as well. Connect
interactively with:

```powershell
docker exec -it paysim-cassandra cqlsh
```

Once Spark has initialized the schema, use CQLSH:

```sql
DESCRIBE KEYSPACE fraud_detection;
SELECT transaction_id, fraud_probability, predicted_class, risk_category
FROM fraud_detection.fraud_predictions
WHERE transaction_id = 'paysim-0000001';
```

Start or stop Cassandra without deleting its named volume:

```powershell
docker compose stop cassandra
docker compose start cassandra
docker compose ps --all
```

The `cassandra_data` volume holds the database files. Do not use
`docker compose down -v` if you need to retain predictions.

### Run the Phase 5 pipeline

Create the topic if needed and start Spark with its existing checkpoint:

```powershell
python -m kafka.topic_manager
docker compose --profile spark up -d --build spark
docker compose logs -f spark
```

The Spark service still uses `checkpoints/financial-transactions`; keep that
directory stable when resuming the Phase 4 query. Start the simulator in a
second terminal:

```powershell
python -m simulator.transaction_simulator --dataset .\paysim.csv --transactions-per-second 100 --max-transactions 1000
```

For each non-empty scored batch, `foreachBatch` validates the prediction
columns, then writes through Spark `foreachPartition`. Each partition opens
one Cassandra session, prepares one insert, and keeps at most 128 requests in
flight; records are not collected on the Spark driver and connections are not
opened per transaction. Empty batches are skipped. The persisted
`model_version` defaults to the metadata model name plus saved best iteration;
set `MODEL_VERSION` only when intentionally overriding that identifier.

### Duplicate handling and recovery

The producer uses Kafka idempotence and `acks=all` for its publish
acknowledgements. Spark tracks Kafka source offsets in its checkpoint, not a
Kafka consumer-group commit. Cassandra uses deterministic transaction IDs as
primary keys, so a retried insert is an upsert to the same logical row rather
than a second row. A retry can refresh the `processing_timestamp`.

These are separate mechanisms, not a distributed exactly-once transaction:
Kafka delivery, Spark checkpoint progress, and Cassandra writes do not commit
atomically. If a batch fails after some writes, the Spark query fails visibly
with its batch ID and transaction ID. Cassandra writes already accepted remain
durable; the checkpoint does not commit the failed batch. Restore Cassandra
and restart Spark with the same checkpoint to replay it. Deterministic
primary-key upserts make that replay duplicate-safe. Do not delete the
checkpoint to recover.

Invalid Kafka records retain Phase 4 invalid-record logging and are never
persisted as valid predictions. No separate dead-letter store is added in this
phase. Local authentication is disabled by default; if enabling it, provide
both `CASSANDRA_USERNAME` and `CASSANDRA_PASSWORD` through environment
configuration, not source code.

### Phase 5 tests

Run all host unit tests:

```powershell
python -m pytest -q
```

Run the real Cassandra CQL integration test in the Spark image, which has the
Python driver installed:

```powershell
docker compose --profile spark run --rm --entrypoint python3 spark /opt/project/tests/integration/test_cassandra_integration.py
```

Run the Spark DataFrame-to-Cassandra integration test inside the Spark image:

```powershell
docker compose --profile spark run --rm -e RUN_SPARK_CASSANDRA_INTEGRATION=1 spark --master "local[2]" /opt/project/tests/integration/test_spark_cassandra.py
```

For a controlled Kafka → Spark → XGBoost → Cassandra run, including duplicate
IDs, invalid input, prediction parity, and a second Spark process resuming the
same isolated checkpoint:

```powershell
$env:RUN_PHASE5_E2E = "1"
python -m pytest -q -s tests\integration\test_phase5_end_to_end.py
Remove-Item Env:RUN_PHASE5_E2E
```

The end-to-end test builds/starts required Compose services, uses unique
controlled IDs, verifies producer acknowledgements and Spark batch metrics,
and queries each expected Cassandra row by primary key. Its test checkpoint
uses a separate ignored directory and does not replace the Phase 4 checkpoint.
Performance output from a small controlled run is a functional measurement,
not a capacity benchmark. Producer rate, Spark rates, per-record inference,
Cassandra write duration, and total batch duration are reported separately.

The environment-specific executed results and explicit NOT RUN items are in
[cassandra_verification_report.md](./cassandra_verification_report.md).

## Phase 6: Streamlit fraud monitoring dashboard

### Data flow and Cassandra query tables

The dashboard is a separate Streamlit service. It reads Cassandra only; it
does not consume Kafka, score transactions, or alter the saved XGBoost
threshold. The original `fraud_detection.fraud_predictions` table and its
transaction-ID primary-key lookup remain the source for exact investigations.
The Spark prediction writer additionally populates:

- `dashboard_predictions_by_hour`: all predictions for recent date/hour views.
- `fraud_alerts_by_hour`: predicted-fraud rows only, for the recent-alert panel.

Both dashboard tables use `(processing_date, hour_bucket)` as a composite
partition key and `processing_timestamp DESC, transaction_id ASC` as clustering
columns. Each query supplies one exact date/hour partition and a `LIMIT`;
queries do not scan the transaction lookup table or use `ALLOW FILTERING`.
Dashboard records expire after 30 days using Cassandra table TTL, while the
original transaction lookup table is unchanged. The table layout is intended
for this project's local monitoring workload, not an unbounded production
traffic guarantee.

The writer checks the existing transaction-ID row before dashboard writes and
reuses its first stored processing timestamp on replay. That keeps a repeated
transaction in the same dashboard date/hour partition and prevents a timestamp
refresh from creating another dashboard row. Kafka uses the transaction ID as
its message key, so repeats are routed to the same Kafka partition and Spark
writer partition. The original prediction table is still updated by
transaction-ID upsert. These writes are not a distributed transaction.

The dashboard queries a selected range of at most two dates (up to 48 hourly
partitions), with at most 200 prediction rows per partition and 100 alert rows
per partition. The UI displays at most 1,000 deduplicated prediction rows.
Prediction, risk, and transaction-type filters are applied to that bounded
result set because those fields are not Cassandra partition keys. KPI labels
and charts describe the records loaded for the selected range and filters,
not global table totals.

### Start the complete demonstration

Copy `.env.example` to `.env` if you want to configure ports, Cassandra
timeouts, dashboard refresh, or credentials. Start Kafka, Cassandra, and the
dashboard:

```powershell
docker compose up -d --build kafka cassandra dashboard
docker compose ps
docker compose logs --tail 100 dashboard
```

Create the Kafka topic and start the existing Spark query (the dashboard
tables are initialized idempotently as part of the Cassandra schema setup):

```powershell
python -m kafka.topic_manager
docker compose --profile spark up -d --build spark
docker compose logs -f spark
```

Start the PaySim simulator in another terminal. Change the dataset/count as
needed for a short demonstration; do not assume any specific row is predicted
as fraud before reading the model output:

```powershell
python -m simulator.transaction_simulator --dataset .\paysim.csv --transactions-per-second 10 --max-transactions 100
```

Open [http://localhost:8501](http://localhost:8501). The dashboard polls
Cassandra approximately every five seconds by default; this is near-real-time
polling, not a WebSocket or browser-pushed stream. Manual refresh and a
refresh-interval control are available in the sidebar. Dashboard and Spark
both connect to Cassandra on the Compose network as `cassandra:9042`; host
tools use `localhost:9042`.

### Dashboard usage and local launch

The sidebar supports date range, predicted class, risk category, transaction
type, auto-refresh, refresh interval, Cassandra status, and a manual refresh.
Overview KPIs distinguish **Predicted Fraud** from **Predicted Normal** and
report fraud probability/risk category from the stored model output. A
prediction is not a ground-truth label or confirmation of criminal fraud.
Charts use only actual bounded Cassandra query results. The alerts table is
read from the fraud-only Cassandra table; select an alert to inspect its
stored details. Transaction explorer uses an exact lookup on
`fraud_predictions.transaction_id`; an unknown ID produces a friendly empty
result.

For host execution, install the separate dashboard dependencies and point the
process at the host-mapped Cassandra port:

```powershell
python -m pip install -r dashboard\requirements.txt
$env:CASSANDRA_HOST = "localhost"
$env:CASSANDRA_PORT = "9042"
python -m streamlit run dashboard\app.py
```

In CQLSH, query a specific hourly partition with an explicit bounded limit:

```sql
SELECT transaction_id, processing_timestamp, transaction_type, amount,
       fraud_probability, predicted_class, risk_category
FROM fraud_detection.dashboard_predictions_by_hour
WHERE processing_date = '2026-11-30' AND hour_bucket = 12
LIMIT 200;

SELECT transaction_id, processing_timestamp, amount, fraud_probability,
       predicted_class, risk_category
FROM fraud_detection.fraud_alerts_by_hour
WHERE processing_date = '2026-11-30' AND hour_bucket = 12
LIMIT 100;
```

For exact transaction investigation, continue to use:

```sql
SELECT transaction_id, step, transaction_type, amount, fraud_probability,
       predicted_class, risk_category, decision_threshold,
       processing_timestamp, model_version
FROM fraud_detection.fraud_predictions
WHERE transaction_id = 'paysim-0000001';
```

The dashboard caches only its Cassandra connection, not result sets; each
refresh can see newly persisted predictions. A Cassandra/query error is logged
by the dashboard and shown as a concise connection warning. The last successful
view is retained in the current Streamlit session when filters match. Cassandra
uses the local single-node, replication-factor-one setup from Phase 5. Query
latency and refresh duration are shown as local observations, not production
scalability claims.

### Phase 6 verification

See [dashboard_verification_report.md](./dashboard_verification_report.md) for
the actual environment versions, executed unit/integration checks, E2E counts,
measured query timings, and untested limitations.

## Troubleshooting

- **Broker connection refused**: check `docker compose ps` and
  `docker compose logs kafka`; start Docker Desktop and run `docker compose up -d`.
- **Topic missing**: run `python -m kafka.topic_manager`.
- **Spark reports missing Kafka data source**: start it with the Compose
  service, which supplies the matching Kafka connector package. The first
  startup needs access to Maven Central to download the connector.
- **Spark reports missing model or XGBoost**: rebuild the custom service image
  with `docker compose --profile spark build spark`; confirm the root-level
  model and metadata artifacts exist and are mounted read-only.
- **A scoring or Cassandra write batch fails**: inspect Spark logs for the
  batch ID and transaction ID. The failed batch is not converted into normal
  predictions; restore the dependency, then restart with the same checkpoint.
- **Wrong broker address**: pass the same `--bootstrap-servers` to topic
  manager, producer/simulator, or consumer.
- **Consumer shows no old events**: use a new `--group-id`; offset reset only
  applies before that group commits offsets.
- **Bad CSV record**: the simulator reports the record number and stops before
  publishing because the CSV is preflighted in full.

## Scope and limitations

- PaySim is synthetic historical data replayed in chronological order; this
  is not a live banking connection.
- A single broker with replication factor one cannot demonstrate multi-broker
  fault tolerance.
- Kafka ingestion transports events; it does not perform fraud detection.
- The saved model is not retrained or modified. `isFraud` is evaluation-only,
  never a model input.
- Post-transaction balances are archival-only and excluded from the prediction
  object.
- Cassandra is a single-node local service with replication factor one; it
  does not provide production fault tolerance or multi-node verification.
- No dashboard is included in Phase 5. Fraud-list and time-range dashboard
  queries require a separately designed Cassandra access pattern.
- A separate dead-letter store is not included; invalid records remain visible
  in Spark logs only.
- With three partitions, consumers can process partitions in parallel, but
  there is no total ordering guarantee between partitions.
