# Phase 6 Dashboard Verification Report

## Environment

- Python: 3.11.18 in the Streamlit container
- Streamlit: 1.67.0
- Pandas: 2.3.3
- Plotly: 6.9.0
- Cassandra Python driver: 3.29.2
- Apache Cassandra: 5.0.4
- Apache Kafka: 3.9.1
- Spark: 4.1.3
- Scala: 2.13.17
- Java: 21
- Python inside Spark: 3.10.12
- Dashboard URL: `http://localhost:8501`

Docker Compose provides separate Kafka, Cassandra, Spark, and dashboard services.
Cassandra uses the persistent `cassandra_data` volume.

## Implementation

The dashboard reads only from Cassandra. It preserves the original
`fraud_detection.fraud_predictions` table for exact transaction-ID lookup and
uses two bounded query tables:

- `dashboard_predictions_by_hour`
- `fraud_alerts_by_hour`

Both query tables use `(processing_date, hour_bucket)` as the partition key
and `processing_timestamp DESC, transaction_id ASC` as clustering columns.
Queries are limited to at most two days or 48 hourly partitions. Each partition
uses a bounded `LIMIT`, and the UI deduplicates and caps displayed rows.
Risk/category/type filters are applied to the bounded result set.

The dashboard uses Streamlit fragment polling with a default five-second
interval. Cassandra result sets are not cached; only the Cassandra session
pair is cached as a Streamlit resource. This is near-real-time polling, not a
browser-pushed WebSocket stream.

## Test Results

| Test | Result | Evidence |
|---|---|---|
| Focused dashboard, writer, and simulator tests | PASS | 33 tests passed |
| Docker Compose configuration | PASS | `docker compose config -q` succeeded |
| Git patch whitespace validation | PASS | `git diff --check` succeeded |
| Streamlit Cassandra unavailable smoke test | PASS | Startup, title, outage warning, and empty state passed |
| Streamlit live Cassandra smoke test | PASS | Live connection, KPIs, charts, and actual records passed |
| Dashboard HTTP health | PASS | `/_stcore/health` returned `ok`; `/` returned HTTP 200 |
| Cassandra CQL schema creation | PASS | Keyspace and all prediction/dashboard tables exist |
| Spark/Cassandra dashboard table integration | PASS | All-prediction, fraud-alert, lookup, limit, duplicate, and outage checks passed |
| Phase 5 Kafka to Spark to XGBoost to Cassandra E2E | PASS | 6 transactions published and acknowledged; duplicate and invalid records covered |
| Dashboard image rebuild | PASS | Rebuilt and restarted successfully |

Earlier host validation reported 51 passed and 3 skipped before the final
focused rerun. The focused rerun executed 33 tests successfully. Skipped tests
were Spark-host, optional Kafka, or optional Phase 5 E2E tests that require
separate container/runtime setup.

## Dashboard Verification

Controlled/live Cassandra counts observed after the final dashboard rebuild:

- Base `fraud_predictions` rows: 23
- `dashboard_predictions_by_hour` logical/dashboard partitions represented: 4
- `fraud_alerts_by_hour` rows: 1

A live browser inspection showed:

- 4 predictions loaded
- 1 predicted fraud
- 3 predicted normal
- 25.00% predicted fraud share
- Average fraud probability: 0.4854
- 1 high-risk prediction

The recent alert browser table contained the controlled E2E transaction
`phase5-e2e-4ef27a9810f34720ba856c9031b2582b-0000001`.

Measured local query latency:

- Dashboard prediction query: 24.762 ms
- Recent fraud-alert query: 23.291 ms
- Exact transaction-ID lookup: 42.213 ms
- Query/refresh timings are local Cassandra measurements, not production
  benchmarks.

Dashboard query errors:

- Cassandra unavailable: displayed a connection warning and no-crash empty state.
- Missing transaction ID: the exact lookup returns a friendly not-found result.
- Invalid date range/filter: the UI and query helpers reject unsupported input.

## Cassandra Integration Verification

The live Cassandra table was queried through CQLSH. An actual fraud alert record
was confirmed:

- Transaction ID:
  `phase5-e2e-4ef27a9810f34720ba856c9031b2582b-0000001`
- Fraud probability: `0.994204`
- Predicted class: `1`
- Risk category: `high`

Additional exact-lookup and dashboard-table checks passed. Duplicate logical
transaction writes use the deterministic transaction-ID primary key or
deterministic dashboard clustering keys and do not create duplicate logical
base-table records.

## End-to-End Results

The existing Phase 5 controlled end-to-end run established:

- 6 transactions published
- 6 Kafka acknowledgements
- 5 initial scored records, including one duplicate
- 1 invalid record rejected
- 4 logical first-run Cassandra records
- 1 resumed prediction after Spark checkpoint restart
- 1 dashboard prediction record was visible in both live smoke/browser checks
- 1 fraud alert was visible
- Exact transaction lookup was successful

## Limitations

- Cassandra is configured for one local node with `SimpleStrategy` replication
  factor 1, not a production multi-node topology.
- Dashboard metrics cover the bounded returned records only. They are model
  predictions and are not verified ground-truth fraud statistics.
- Existing Phase 5 records are not backfilled into the new dashboard tables;
  replaying or republishing existing transactions, or new predictions, populates
  them.
- Dashboard tables retain data for 30 days according to their table TTL.
- Refresh is near-real-time polling; it is not server-pushed streaming.
- No production throughput or scalability benchmark was run.
- The transaction-ID lookup can support exact lookup only; arbitrary recent
  time/risk/type searches use the bounded hourly dashboard partitions.
- Multi-table Cassandra writes are not distributed transactions, so a partial
  failure can require Spark replay.
