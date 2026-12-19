-- DE-016 dashboard-ready views (Databricks SQL). Denominators are stated in each comment. Created in raja_b.monitoring.
CREATE OR REPLACE VIEW raja_b.monitoring.v_run_health AS
  -- one row per pipeline run (layer='pipeline'); success_rate denominator = all runs
  SELECT run_id, batch_id, attempt_no, is_replay, status, started_at, duration_seconds, source_count, valid_count, inserted_count,
         unchanged_count, quarantined_count, duplicate_count, late_count, error_code
  FROM raja_b.monitoring.pipeline_runs WHERE layer = 'pipeline';

CREATE OR REPLACE VIEW raja_b.monitoring.v_run_success_rate AS
  -- denominator: all pipeline runs. SUCCESS_WITH_QUARANTINE counts as completed (not failed).
  SELECT count(*) AS runs, sum(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_runs,
         round(1 - sum(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) / count(*), 4) AS completion_rate,
         sum(CASE WHEN is_replay THEN 1 ELSE 0 END) AS replay_runs
  FROM raja_b.monitoring.v_run_health;

CREATE OR REPLACE VIEW raja_b.monitoring.v_layer_counts AS
  -- input / accepted / quarantined per batch attempt; source = valid + quarantined (accepted_new + unchanged = valid)
  SELECT batch_id, attempt_no, status, source_count AS input_rows, valid_count AS accepted_rows, inserted_count AS accepted_new,
         unchanged_count AS accepted_already_present, quarantined_count AS quarantined_rows, duplicate_count
  FROM raja_b.monitoring.v_run_health;

CREATE OR REPLACE VIEW raja_b.monitoring.v_quality_rule_failures AS
  -- failure_rate denominator = checked_count (source rows of that entity in the run)
  SELECT batch_id, run_id, entity, rule_code, check_type, status, checked_count, failed_count, round(failure_rate, 4) AS failure_rate, sample_keys, details, checked_at
  FROM raja_b.monitoring.data_quality_results WHERE status IN ('FAIL', 'WARN');

CREATE OR REPLACE VIEW raja_b.monitoring.v_quarantine_summary AS
  SELECT batch_id, entity, rule_code, count(*) AS quarantined_rows, min(reason) AS example_reason, min(record_key) AS example_key
  FROM raja_b.silver.quarantine_records GROUP BY batch_id, entity, rule_code;

CREATE OR REPLACE VIEW raja_b.monitoring.v_duplicates AS
  SELECT batch_id, attempt_no, is_replay, duplicate_count, unchanged_count AS replayed_already_present, status
  FROM raja_b.monitoring.v_run_health WHERE duplicate_count > 0;

CREATE OR REPLACE VIEW raja_b.monitoring.v_freshness AS
  -- late-but-valid events per batch; late = event_timestamp earlier than the batch window start; arrival delay = available_at - event_timestamp (all events)
  SELECT batch_id, count(*) AS events, sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_events,
         round(sum(CASE WHEN is_late THEN 1 ELSE 0 END) / count(*), 4) AS late_rate, max(lateness_hours) AS max_arrival_delay_hours
  FROM raja_b.silver.delivery_events_clean GROUP BY batch_id;

CREATE OR REPLACE VIEW raja_b.monitoring.v_anomalies AS
  SELECT snapshot_id, shipment_id, metric_value AS delay_hours, baseline_n, baseline_q1, baseline_q3, threshold, anomaly_score, anomaly_reason
  FROM raja_b.gold.operational_risk WHERE is_anomaly;

CREATE OR REPLACE VIEW raja_b.monitoring.v_high_risk_shipments AS
  SELECT r.snapshot_id, r.shipment_id, r.risk_score, r.risk_level, r.is_anomaly, r.is_overdue_undelivered, r.missing_event_indicator, f.carrier_id, f.latest_event_type
  FROM raja_b.gold.operational_risk r JOIN raja_b.gold.shipment_features f USING (snapshot_id, shipment_id) WHERE r.risk_level = 'HIGH';

CREATE OR REPLACE VIEW raja_b.monitoring.v_recent_incidents AS
  SELECT i.created_at, i.batch_id, r.status AS run_status, r.error_code, r.quarantined_count, i.explanation_source, i.human_approval_required, i.final_explanation
  FROM raja_b.monitoring.incident_explanations i LEFT JOIN raja_b.monitoring.pipeline_runs r ON r.run_id = i.run_id AND r.layer = 'pipeline';

CREATE OR REPLACE VIEW raja_b.monitoring.v_traceability AS
  -- source-to-Gold lineage for one event: bronze row -> silver event -> gold snapshot membership
  SELECT e.event_id, e.shipment_id, e.bronze_row_id, e.source_file, e.batch_id, f.snapshot_id, f.as_of_timestamp
  FROM raja_b.silver.delivery_events_clean e LEFT JOIN raja_b.gold.shipment_features f
    ON f.shipment_id = e.shipment_id AND array_contains(f.source_batch_ids, e.batch_id)
