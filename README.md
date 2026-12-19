# DE-016 — Feature Data Pipeline Reliability (Logistics Edition)

A Databricks proof of concept that makes a logistics feature pipeline **reliable and explainable**: it ingests shipment and delivery-event data in two formats, keeps the raw evidence, validates and curates it through a Bronze → Silver → Gold lakehouse, publishes reproducible point-in-time features, scores operational anomalies, explains incidents from real evidence, and exposes pipeline health in a dashboard and an app.

Everything runs in the Unity Catalog **`raja_b`** on synthetic data only. The whole flow is deployed to a Databricks workspace as a Declarative Automation Bundle (Job + dashboard + app).

---

## 1. Problem statement

Logistics teams build ML and reporting features (delay, on-time rate, risk) from carrier feeds that are messy in predictable ways:

| Failure mode | What goes wrong downstream |
|---|---|
| Duplicate or replayed batches | Counts and averages are inflated |
| Missing keys, malformed timestamps or numbers | Rows silently dropped or crash the job |
| Late-arriving events | Historical features change after the fact (**data leakage** in model training and audits) |
| Schema drift in the source | Jobs break, or new columns/types corrupt tables |
| No audit trail | Nobody can say what failed, which records were affected, or whether a retry is safe |

**Goal of the POC:** show that a small, native-Databricks pipeline can (1) never lose records silently, (2) be safely re-run, (3) produce features that can be reproduced for a past cut-off, (4) detect unusual delays with an explainable method, and (5) give operators evidence-based incident summaries, with a human approving any remediation.

### Success criteria (and where they are demonstrated)

| # | Criterion | Evidence |
|---|---|---|
| 1 | Re-run the documented workflow in the workspace | Job `DE-016 Logistics Reliability Pipeline` |
| 2 | Trace a record Bronze → Silver → Gold | `T1_happy_path`, view `v_traceability` |
| 3 | See quality failures and affected records in quarantine | `T3_invalid_records`, app "Quarantine evidence" tab |
| 4 | Re-run the same batch without duplicating curated records | `T2_duplicate_replay` |
| 5 | Inspect a deliberately injected fault and its evidence | Batches B002 and B004 |
| 6 | Understand an anomaly score from its inputs | `T6_anomaly`, `v_anomalies` |
| 7 | See pipeline health and incidents in a dashboard | Lakeview dashboard + `v_*` views |
| 8 | AI incident summary grounded in monitoring evidence, with a deterministic fallback | `T8_incident_explanation` |

---

## 2. Solution implemented

### Architecture

```
 shipments.csv ──────────┐
 delivery_events.json ───┤  Unity Catalog volume  raja_b.bronze.landing
                         ▼
 BRONZE   shipments_raw, delivery_events_raw
          append-only, all STRING, one row per source row per ingestion attempt,
          source file + batch_id + attempt_id + ingested_at + available_at + raw record
                         │  validate into staging tables  ──►  SCHEMA GATE
                         │                                      fail → every row quarantined, batch FAILED,
                         ▼                                             curated tables untouched
 SILVER   shipments_clean, delivery_events_clean     (idempotent MERGE on business key)
          quarantine_records                          (rule code, reason, lineage, raw record)
                         │  as_of_timestamp + knowledge_cutoff
                         ▼
 GOLD     shipment_features, delivery_performance, operational_risk
          (snapshot_id = as_of | knowledge_cutoff, feature_hash for reproducibility)
                         │
 MONITORING  pipeline_runs, data_quality_results, pipeline_errors,
             incident_explanations, approval_audit, test_results, injected_labels
             + views v_*  ──►  Lakeview dashboard · Streamlit app (Databricks Apps)
```

Compute is the serverless SQL warehouse `raja_b`; orchestration is a Lakeflow Job whose serverless Python tasks call the code in `src/`.

### Key design decisions

* **Raw evidence is never discarded.** Bronze keeps every row and every ingestion attempt as strings. Invalid rows go to `quarantine_records` with a rule code, human-readable reason, source file, Bronze row id and the raw record.
* **Safe retries (idempotency).** Curated writes are `MERGE`s on `shipment_id` / `event_id`; quarantine is a `MERGE` on `sha2(bronze_row_id | rule)`; Gold is a `MERGE` on `(snapshot_id, shipment_id)`. Bronze row ids are deterministic. The guarantee demonstrated is *at-least-once ingestion with idempotent curated state* — **not** exactly-once.
* **Event time vs availability time.** `event_timestamp` is business time; `available_at` is when a batch became available to the platform; `ingested_at` is wall-clock lineage. An event is visible to a snapshot only if `event_time <= as_of_timestamp AND available_at <= knowledge_cutoff`. A late event is **kept and labelled** (`is_late`, `lateness_hours`), never rejected for being late.
* **Controlled schema evolution.** Expected columns are registered in `config/pipeline_config.json`. Only pre-approved additive columns (`priority_flag`, `device_id`) are accepted (logged as WARN). An unapproved column, a missing required column, or ≥ 50 % type failures on the key timestamp fails the batch before any curated write. No `mergeSchema` / auto-evolution is enabled.
* **Explainable anomaly heuristic (not a trained model).** IQR on `delay_hours` of shipments delivered and visible in the same snapshot: `threshold = max(Q3 + 1.5 × IQR, 24 h)`, `score = (delay − Q3) / IQR`. Baseline size < 30 or IQR = 0 → `NOT_SCORED` (no fabricated score). Baseline, sample size, threshold, score and reason are stored on every row.
* **Operational risk formula.** `risk = 0.6·anomaly + 0.25·overdue-undelivered + 0.15·missing-events`; HIGH when ≥ 0.6.
* **AI only summarises evidence.** `ai_gen` receives a compact JSON evidence object built from the monitoring tables and must label causes as hypotheses. Prompt, evidence, raw output and a deterministic fallback explanation are all stored. Whether human approval is needed is decided by a rule, not by the AI. Nothing is ever executed automatically; approvals are recorded (simulated) in `approval_audit`.

### Synthetic data and named test batches

Generated deterministically by `data/generate_synthetic_data.py` (fixed seed).

| Batch | Mode | Content | Expected outcome |
|---|---|---|---|
| **B001** | happy path | 150 shipments, 619 events (3 shipments with injected extreme delays) | all valid |
| **B002** | faults + late events | 26 shipments, 85 events: duplicates, missing keys, bad timestamps/numbers/types, orphan reference, future event, malformed JSON line, 6 late-arriving valid events | 15 rows quarantined, 6 late events retained |
| **B003** | approved additive drift | `priority_flag` (CSV) and `device_id` (JSON) | accepted, WARN logged |
| **B004** | incompatible drift | unapproved `carrier_notes` column + epoch-integer timestamps | batch FAILED safely, 0 curated rows, 25 rows quarantined, incident raised |

Replaying a batch (running B001 again) is the duplicate-batch test.

### Results (final clean run in the workspace)

| Check | Result |
|---|---|
| Happy path B001 | 769 rows in, 769 accepted, 0 quarantined |
| Replay of B001 | 0 inserted, 769 unchanged; Silver keys stay unique (150 shipments, 619 events); Bronze keeps each attempt |
| B002 invalid data | 15 quarantined (6 shipment, 9 event), 96 accepted; every quarantined row has reason + lineage + a Bronze row |
| B003 | 34 rows accepted, approved additive columns logged as WARN |
| B004 | FAILED as designed; 0 curated rows; 25 rows quarantined; error + incident logged |
| Point in time | Snapshot `as-of 2026-12-12` has an identical digest before and after the late batch and after rebuilds; a hindsight snapshot would change 6 shipments (leakage avoided); the 2026-12-16 snapshot includes them |
| Anomaly | The 3 injected extreme delays detected, 0 false positives among 140 delivered shipments (precision = recall = 1.0 on this synthetic set); insufficient baseline (n = 17) → not scored |
| Reconciliation | For every run: source rows = valid + quarantined |
| Tests | 9 integration tests passed in the workspace |

Detailed evidence: [`evidence/test_results.json`](evidence/test_results.json), [`evidence/workspace_summary.json`](evidence/workspace_summary.json).

---

## 3. Folder structure

```
.
├── README.md                          ← this file
├── databricks.yml                     bundle definition (target dev)
├── requirements.txt                   databricks-sdk, pytest
├── resources/
│   ├── de016_pipeline.job.yml         serverless Job: 12 tasks (setup → B001 → snapshot A → replay → B002 → B003 → B004 → snapshot B → incidents → views → tests)
│   ├── de016_dashboard.dashboard.yml  Lakeview dashboard resource
│   └── de016_app.app.yml              Databricks App resource (user authorization, scope sql)
├── config/
│   └── pipeline_config.json           expected schemas, approved additive columns, allowed values, anomaly + risk parameters, AI limits
├── data/
│   ├── generate_synthetic_data.py     deterministic generator for batches B001–B004 + injected labels
│   └── generated/                     sample CSV/JSON per batch, batches.json (manifest), injected_labels.json
├── src/
│   ├── sql_client.py                  SQL warehouse client (SDK); CLI profile locally, job identity in the workspace
│   ├── ingestion.py                   Bronze: upload to volume, raw load, schema-drift capture
│   ├── quality_checks.py              rule catalogue, schema gate, data-quality result logging
│   ├── transformations.py             Silver staging/validation/quarantine/MERGE; Gold point-in-time feature SQL
│   ├── anomaly_scoring.py             IQR anomaly + operational risk
│   ├── audit_logger.py                writes runs, errors and DQ results to monitoring tables
│   ├── incident_intelligence.py       evidence object, ai_gen call, deterministic fallback, simulated approval
│   └── pipeline.py                    orchestrator CLI: setup · reset · run-batch · gold · run-all
├── jobs/
│   └── run_task.py                    entry point for the Job's serverless Python tasks
├── sql/
│   ├── create_objects.sql             schemas, volume and all tables (idempotent DDL)
│   └── dashboard_queries.sql          11 monitoring views (v_*) feeding the dashboard and app
├── dashboards/
│   └── de016_reliability.lvdash.json  Lakeview dashboard definition
├── app/
│   ├── app.py                         Streamlit exception-review app
│   ├── app.yaml                       app command + warehouse resource binding
│   └── requirements.txt
├── tests/
│   ├── _support.py                    helpers; records evidence to monitoring.test_results
│   ├── test_quality.py                happy path, invalid records, reconciliation
│   ├── test_idempotency.py            duplicate replay, point-in-time reproducibility, late event
│   └── test_failure_scenarios.py      schema drift, anomaly, insufficient baseline, incident explanation
├── docs/
│   ├── architecture.md                layers, rules, point-in-time and idempotency design
│   ├── implementation_notes.md        limitations and platform notes
│   ├── demo_script.md                 5–7 minute walkthrough
│   └── DE-016_Reliability_POC.pptx       7-slide summary deck
└── evidence/
    ├── test_results.json              evidence recorded by the 9 tests
    └── workspace_summary.json         row counts, run health, quarantine, anomalies, incidents from the final run
```

### Unity Catalog objects (all in `raja_b`)

| Schema | Objects |
|---|---|
| `bronze` | `shipments_raw`, `delivery_events_raw`, volume `landing` |
| `silver` | `shipments_clean`, `delivery_events_clean`, `quarantine_records`, transient `stg_shipments_validated`, `stg_events_validated` |
| `gold` | `shipment_features`, `delivery_performance`, `operational_risk` |
| `monitoring` | `pipeline_runs`, `data_quality_results`, `pipeline_errors`, `incident_explanations`, `approval_audit`, `injected_labels`, `test_results`, views `v_run_health`, `v_run_success_rate`, `v_layer_counts`, `v_quality_rule_failures`, `v_quarantine_summary`, `v_duplicates`, `v_freshness`, `v_anomalies`, `v_high_risk_shipments`, `v_recent_incidents`, `v_traceability` |

---

## 4. Deployed workspace components

| Component | What it does |
|---|---|
| **Job** `DE-016 Logistics Reliability Pipeline` | Runs the full scenario on serverless compute. Parameter `clean_start=true` first drops only this project's tables in `raja_b`. Daily schedule defined but **paused**. |
| **Dashboard** `DE-016 Logistics Pipeline Reliability` | KPIs, rows by run (input = accepted + quarantined), quarantine by rule, late events, run audit, anomalies, high-risk shipments, incidents. |
| **App** `de016-ops-<user>` (Streamlit) | Runs, quarantine evidence, anomalies, incidents with AI + fallback explanation and evidence, and simulated approval. Its only write is a decision row in `monitoring.approval_audit`; it never changes business data or triggers a replay. Runs with the viewer's own permissions (user authorization, scope `sql`). |

---

## 5. How to run

### Prerequisites
* Python 3.10+, `pip install -r requirements.txt`
* Databricks CLI (≥ 0.270) authenticated to your workspace
* A serverless SQL warehouse and a Unity Catalog catalog named `raja_b` that you can create schemas in

### Adapt to your workspace
* `config/pipeline_config.json` → `warehouse_id`
* `databricks.yml` → `workspace.host` and the `warehouse_id` variable default
* Optional: set the CLI profile for local runs with the env var `DE016_PROFILE` (default `diggibyte`)

### Option A — in the workspace (recommended)
```powershell
databricks bundle validate --strict -t dev --profile <profile>
databricks bundle deploy   -t dev --profile <profile>
databricks bundle run de016_pipeline -t dev --profile <profile>   # full flow incl. tests
databricks bundle run de016_ops      -t dev --profile <profile>   # (re)start the app
```
Open the app once and authorize it (OAuth consent for user authorization).

### Option B — from your machine
```powershell
python data/generate_synthetic_data.py --out data/generated
python src/pipeline.py setup
python src/pipeline.py run-all                  # B001, snapshot A, replay, B002, B003, B004, snapshot B, incidents, views
cd tests; python -m pytest -q                   # 9 integration tests against the workspace
```
Single steps: `python src/pipeline.py run-batch B002`, `python src/pipeline.py gold --as-of "2026-12-12 00:00:00" [--knowledge-cutoff "..."]`, `python src/incident_intelligence.py --batch B004 [--no-ai]`.

### Cleanup
`python src/pipeline.py reset` drops only this project's tables in `raja_b` (schemas, volume and views are kept). `databricks bundle destroy -t dev` removes the Job, dashboard and app.

---

## 6. Limitations and honest notes

* **Anomaly scoring is a POC heuristic.** Perfect precision/recall on 3 injected delays in 150 synthetic shipments says nothing about real-world calibration.
* **`ai_gen`** was the only AI SQL function that worked in the target workspace (`ai_query` on pay-per-token models was disabled). Its explanations are serviceable but generic; the deterministic fallback is always stored. A full run uses 2 AI calls (cap: 5).
* **Idempotency guarantee** is at-least-once ingestion with idempotent curated state, not exactly-once.
* **Shipment revisions** after a snapshot's cut-off are flagged (`SHIPMENT_REVISED_AFTER_CUTOFF`) but attribute history is not versioned; the test data contains no revisions, so this path is untested.
* **Orphan events** (shipment not yet known) are quarantined and are not re-evaluated automatically; replaying the batch re-evaluates them.
* **CSV parsing** maps columns by header position and does not support quoted fields containing commas (the synthetic data has none).
* **Tests are integration tests** against the live workspace tables; they replay B001 each run, which adds audited replay rows.
* No classic clusters existed in the target workspace, so there is no `notebooks/` folder; the Job runs serverless Python tasks that call `src/`.
* More detail: [`docs/implementation_notes.md`](docs/implementation_notes.md).
