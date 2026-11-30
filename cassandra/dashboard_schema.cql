CREATE TABLE IF NOT EXISTS fraud_detection.dashboard_predictions_by_hour (
  processing_date date,
  hour_bucket int,
  processing_timestamp timestamp,
  transaction_id text,
  step int,
  transaction_type text,
  amount double,
  fraud_probability double,
  predicted_class int,
  risk_category text,
  decision_threshold double,
  model_version text,
  PRIMARY KEY ((processing_date, hour_bucket), processing_timestamp, transaction_id)
) WITH CLUSTERING ORDER BY (processing_timestamp DESC, transaction_id ASC)
AND default_time_to_live = 2592000;

CREATE TABLE IF NOT EXISTS fraud_detection.fraud_alerts_by_hour (
  processing_date date,
  hour_bucket int,
  processing_timestamp timestamp,
  transaction_id text,
  step int,
  transaction_type text,
  amount double,
  fraud_probability double,
  predicted_class int,
  risk_category text,
  decision_threshold double,
  model_version text,
  PRIMARY KEY ((processing_date, hour_bucket), processing_timestamp, transaction_id)
) WITH CLUSTERING ORDER BY (processing_timestamp DESC, transaction_id ASC)
AND default_time_to_live = 2592000;
