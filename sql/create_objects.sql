-- DE-016 object DDL. All objects live in the existing Unity Catalog `raja_b`. Idempotent (IF NOT EXISTS).
CREATE SCHEMA IF NOT EXISTS raja_b.bronze;
CREATE SCHEMA IF NOT EXISTS raja_b.silver;
CREATE SCHEMA IF NOT EXISTS raja_b.gold;
CREATE SCHEMA IF NOT EXISTS raja_b.monitoring;
CREATE VOLUME IF NOT EXISTS raja_b.bronze.landing;

-- ---------------- BRONZE (raw evidence, append-only, one row per source row per ingestion attempt) ----------------
CREATE TABLE IF NOT EXISTS raja_b.bronze.shipments_raw (
  bronze_row_id STRING, batch_id STRING, attempt_id STRING, source_file STRING,
  ingested_at TIMESTAMP, available_at TIMESTAMP, schema_version STRING,
  source_columns STRING, extra_columns STRING,
  shipment_id STRING, origin STRING, destination STRING, shipment_created_at STRING,
  promised_delivery_at STRING, carrier_id STRING, service_level STRING, declared_weight_kg STRING,
  raw_record STRING);
CREATE TABLE IF NOT EXISTS raja_b.bronze.delivery_events_raw (
  bronze_row_id STRING, batch_id STRING, attempt_id STRING, source_file STRING,
  ingested_at TIMESTAMP, available_at TIMESTAMP, schema_version STRING,
  parse_ok BOOLEAN, source_columns STRING, extra_columns STRING,
  event_id STRING, shipment_id STRING, event_type STRING, event_timestamp STRING,
  event_location STRING, source_system STRING, raw_payload STRING);

-- ---------------- SILVER ----------------
-- priority_flag / device_id are the explicitly approved additive columns (pre-registered, no auto schema merge).
CREATE TABLE IF NOT EXISTS raja_b.silver.shipments_clean (
  shipment_id STRING, origin STRING, destination STRING, shipment_created_at TIMESTAMP,
  promised_delivery_at TIMESTAMP, carrier_id STRING, service_level STRING, declared_weight_kg DOUBLE,
  priority_flag STRING, planned_transit_hours DOUBLE, record_hash STRING,
  first_batch_id STRING, last_batch_id STRING, available_at TIMESTAMP, last_available_at TIMESTAMP,
  bronze_row_id STRING, source_file STRING, processed_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS raja_b.silver.delivery_events_clean (
  event_id STRING, shipment_id STRING, event_type STRING, event_timestamp TIMESTAMP,
  event_location STRING, source_system STRING, device_id STRING,
  batch_id STRING, available_at TIMESTAMP, is_late BOOLEAN, lateness_hours DOUBLE,
  bronze_row_id STRING, source_file STRING, ingested_at TIMESTAMP, processed_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS raja_b.silver.quarantine_records (
  quarantine_id STRING, entity STRING, batch_id STRING, run_id STRING, bronze_row_id STRING,
  source_file STRING, record_key STRING, rule_code STRING, reason STRING, raw_record STRING,
  ingested_at TIMESTAMP, quarantined_at TIMESTAMP);

-- ---------------- GOLD (point-in-time snapshots; key = snapshot_id + business key) ----------------
CREATE TABLE IF NOT EXISTS raja_b.gold.shipment_features (
  snapshot_id STRING, as_of_timestamp TIMESTAMP, knowledge_cutoff TIMESTAMP, feature_generated_at TIMESTAMP,
  shipment_id STRING, origin STRING, destination STRING, carrier_id STRING, service_level STRING,
  event_count BIGINT, latest_event_type STRING, latest_event_location STRING, latest_event_ts TIMESTAMP,
  hours_since_last_event DOUBLE, planned_transit_hours DOUBLE, observed_elapsed_hours DOUBLE,
  is_delivered BOOLEAN, delivered_at TIMESTAMP, delay_hours DOUBLE, is_late_delivery BOOLEAN,
  is_overdue_undelivered BOOLEAN, missing_event_indicator BOOLEAN, late_event_count BIGINT,
  shipment_revised_after_cutoff BOOLEAN, source_batch_ids ARRAY<STRING>, quality_status STRING, feature_hash STRING);
CREATE TABLE IF NOT EXISTS raja_b.gold.delivery_performance (
  snapshot_id STRING, as_of_timestamp TIMESTAMP, knowledge_cutoff TIMESTAMP, feature_generated_at TIMESTAMP,
  carrier_id STRING, service_level STRING, shipments BIGINT, delivered BIGINT, late_deliveries BIGINT,
  on_time_rate DOUBLE, avg_delay_hours DOUBLE, max_delay_hours DOUBLE, overdue_undelivered BIGINT);
CREATE TABLE IF NOT EXISTS raja_b.gold.operational_risk (
  snapshot_id STRING, as_of_timestamp TIMESTAMP, knowledge_cutoff TIMESTAMP, feature_generated_at TIMESTAMP,
  shipment_id STRING, input_metric STRING, metric_value DOUBLE, baseline_n BIGINT, baseline_q1 DOUBLE,
  baseline_median DOUBLE, baseline_q3 DOUBLE, baseline_iqr DOUBLE, threshold DOUBLE, anomaly_score DOUBLE,
  anomaly_status STRING, is_anomaly BOOLEAN, anomaly_reason STRING,
  is_overdue_undelivered BOOLEAN, missing_event_indicator BOOLEAN,
  risk_score DOUBLE, risk_level STRING, method STRING);

-- ---------------- MONITORING ----------------
CREATE TABLE IF NOT EXISTS raja_b.monitoring.pipeline_runs (
  run_id STRING, batch_id STRING, attempt_no INT, is_replay BOOLEAN, layer STRING, step STRING, status STRING,
  started_at TIMESTAMP, ended_at TIMESTAMP, duration_seconds DOUBLE,
  source_count BIGINT, valid_count BIGINT, inserted_count BIGINT, updated_count BIGINT, unchanged_count BIGINT,
  quarantined_count BIGINT, duplicate_count BIGINT, late_count BIGINT, error_code STRING, error_message STRING);
CREATE TABLE IF NOT EXISTS raja_b.monitoring.data_quality_results (
  run_id STRING, batch_id STRING, layer STRING, entity STRING, rule_code STRING, check_type STRING,
  status STRING, checked_count BIGINT, failed_count BIGINT, failure_rate DOUBLE, threshold DOUBLE,
  details STRING, sample_keys STRING, checked_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS raja_b.monitoring.pipeline_errors (
  error_id STRING, run_id STRING, batch_id STRING, layer STRING, step STRING, error_code STRING,
  error_message STRING, detail STRING, created_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS raja_b.monitoring.incident_explanations (
  incident_id STRING, run_id STRING, batch_id STRING, created_at TIMESTAMP, evidence_json STRING,
  prompt STRING, ai_function STRING, ai_status STRING, ai_output STRING,
  fallback_explanation STRING, final_explanation STRING, explanation_source STRING,
  human_approval_required BOOLEAN, proposed_action STRING);
CREATE TABLE IF NOT EXISTS raja_b.monitoring.approval_audit (
  approval_id STRING, incident_id STRING, action STRING, decision STRING, decided_by STRING,
  decided_at TIMESTAMP, note STRING, simulated BOOLEAN);
CREATE TABLE IF NOT EXISTS raja_b.monitoring.injected_labels (
  label_type STRING, business_key STRING, batch_id STRING, detail STRING);
CREATE TABLE IF NOT EXISTS raja_b.monitoring.test_results (
  test_run_id STRING, test_name STRING, status STRING, evidence STRING, executed_at TIMESTAMP)
