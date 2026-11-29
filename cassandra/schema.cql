CREATE KEYSPACE IF NOT EXISTS fraud_detection
WITH replication = {
  'class': 'SimpleStrategy',
  'replication_factor': 1
};

CREATE TABLE IF NOT EXISTS fraud_detection.fraud_predictions (
  transaction_id text PRIMARY KEY,
  step int,
  transaction_type text,
  amount double,
  fraud_probability double,
  predicted_class int,
  risk_category text,
  decision_threshold double,
  processing_timestamp timestamp,
  model_version text
);
