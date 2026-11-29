# PaySim transaction replay to Kafka

This Phase 2 project replays the supplied synthetic PaySim CSV into a local
Apache Kafka topic. It provides transaction simulation, JSON event validation,
a Kafka producer, a verification consumer, and unit/integration tests. It does
not load or change the saved XGBoost model.

## Architecture

```text
paysim.csv -> Python simulator -> Kafka producer -> Kafka broker
                                              -> financial-transactions
                                                    -> verification consumer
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

## Troubleshooting

- **Broker connection refused**: check `docker compose ps` and
  `docker compose logs kafka`; start Docker Desktop and run `docker compose up -d`.
- **Topic missing**: run `python -m kafka.topic_manager`.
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
- Spark Structured Streaming and Cassandra are deliberately not included in
  this phase. In Phase 3, Spark can read the Kafka topic and select only
  `transaction_id` plus the five fields inside `prediction` before invoking
  the model inference function. Keep archival/evaluation fields out of that
  model-input projection.
- With three partitions, consumers can process partitions in parallel, but
  there is no total ordering guarantee between partitions.
