# DE-016 architecture

```
shipments.csv ──┐                       ┌─ monitoring.pipeline_runs / data_quality_results / pipeline_errors
delivery_events.json ─┤ UC volume       │          incident_explanations / approval_audit / test_results
                ▼  raja_b.bronze.landing│
BRONZE  shipments_raw, delivery_events_raw   (append-only, all STRING, one row per source row per attempt)
   │  stage + validate (stg_* tables) ── schema gate ── FAIL → quarantine all rows, batch FAILED, curated untouched
   ▼
SILVER  shipments_clean, delivery_events_clean (MERGE on business key)   quarantine_records (rule, reason, lineage, raw)
   ▼  as_of_timestamp + knowledge_cutoff
GOLD    shipment_features, delivery_performance, operational_risk   (snapshot_id = as_of | knowledge_cutoff)
   ▼
monitoring.v_* views (dashboard SQL)
```
Everything lives in the existing Unity Catalog `raja_b` (schemas bronze, silver, gold, monitoring; volume `raja_b.bronze.landing`).
Compute is the serverless SQL warehouse `raja_b`; orchestration is a local Python runner using the Databricks SDK (no clusters were available in the workspace).

## Key rules
* **Event time vs availability time.** `event_timestamp` is the business time. `available_at` is the logical time a batch became available (from the batch manifest);
  `ingested_at` is the wall-clock load time kept as lineage. Point-in-time visibility: `event_time <= as_of_timestamp AND available_at <= knowledge_cutoff` (cutoff defaults to as-of).
* **Late events.** An event is *late* if `event_timestamp < batch window_start`. Late-but-valid events are kept, flagged `is_late`, with `lateness_hours`.
* **Idempotency.** Curated writes are `MERGE` on `shipment_id` / `event_id`; quarantine is `MERGE` on `sha2(bronze_row_id|rule)`; Gold is `MERGE` on `(snapshot_id, shipment_id)`.
  `bronze_row_id` is deterministic, Bronze keeps each attempt (`attempt_id`). Guarantee demonstrated: *at-least-once ingestion + idempotent curated state* (not exactly-once).
* **Schema control.** Registered columns in `config/pipeline_config.json`. Approved additive columns (`priority_flag`, `device_id`) are pre-created in Silver, logged as WARN. Any unapproved
  column, missing required column, or >= 50% type failure on the key timestamp fails the batch before any curated write; no `mergeSchema`/auto-evolution is enabled.
* **Anomaly heuristic.** IQR on `delay_hours` of shipments delivered and visible in the same snapshot; `threshold = max(Q3 + 1.5*IQR, 24h)`; `score = (delay-Q3)/IQR`; baseline n < 30 or IQR = 0 → NOT_SCORED.
  Risk = 0.6·anomaly + 0.25·overdue-undelivered + 0.15·missing-event (HIGH ≥ 0.6). POC heuristic, not a calibrated model.
* **AI.** `ai_gen` (the only AI SQL function tested working; `ai_query` on pay-per-token endpoints is disabled in this workspace) summarises a JSON evidence object built from monitoring tables.
  Prompt, evidence, raw output and a deterministic fallback are persisted. Approval flag is rule-based, not AI-decided. No remediation is executed.
