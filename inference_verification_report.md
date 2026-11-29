# Phase 4: XGBoost Streaming Inference Verification

## Runtime and model contract

- Spark 4.1.3, Java 21.0.11, Scala 2.13.17, Python 3.10.12, XGBoost 3.2.0.
- The Spark image's XGBoost 3.2.0 loads the unchanged native model artifact (saved with XGBoost 3.4.1).
- `model_metadata.json` is the feature contract: nine ordered float32 features (four numeric values followed by five transaction-type one-hot values), threshold `0.982893168926239`, and saved best iteration 271.
- Standalone and Spark inference parity was verified for the same transaction: probability `0.228253096`. Spark scoring uses trees through the saved early-stopping iteration.
- Evaluation labels, customer identifiers, flagged-fraud fields, and post-transaction balances are excluded from the model feature projection.

## Automated and live verification

- Final host test suite: **24 passed, 2 skipped**. The skips require a running Spark container or Kafka integration setup.
- Spark-container tests: **4 passed**.
- Live Kafka-to-Spark-to-XGBoost run on Spark 4.1.3: **5/5 events scored**, **2 normal**, **3 fraud**, **0 invalid**. The producer received five delivery acknowledgements and reported zero failures.
- A prior Spark 4.1.0 live attempt failed in Kafka source progress reporting; the final demonstration used Spark 4.1.3.
- Checkpoint restart passed: the query restarted with the same checkpoint, processed the single newly published event `paysim-0000001`, and emitted no replay of the previously committed five-event batch. The resumed event was scored as normal with probability `0.0001134819`; invalid count was zero.
- The first bounded checkpoint-resume attempt emitted an empty batch before the new transaction was published and timed out. The successful second run superseded it.

## Measured local demonstration

The five-event demo is a small local run, not a production benchmark:

- Producer configured for 10 transactions/second; measured approximately 7.045 transactions/second.
- Spark batch duration: 24,441.530 ms; Kafka-to-processing latency: 6,077.890 ms average.
- Model inference: 10.807 ms/record average, approximately 92.532 inference rows/second.
- End-to-end processed rate: approximately 0.205 rows/second for this run, including startup, validation, and reporting overhead.
- The separate checkpoint-resume check processed one new row in a 28,397 ms batch (0.035 rows/second, 59.226 ms inference, 145,017 ms reported processing latency). Startup and the delay between publish and resume make this unsuitable as a throughput result.
- No 100, 500, or 1,000 transactions/second controlled experiments were performed.

These are distinct measures: producer acknowledgements/rate, Spark end-to-end processing rate, and the per-record model inference estimate. They should not be treated as interchangeable throughput claims.

## Limitations and next phase

Predictions and invalid records are reported to console; there is no durable prediction sink or dead-letter store yet. The local demonstration does not establish multi-node fault tolerance or production capacity. Next, complete checkpoint-resume verification and add Cassandra persistence in the following phase.
