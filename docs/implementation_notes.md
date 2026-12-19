# Implementation notes / limitations

* No classic clusters exist in the workspace; all processing is SQL on the `raja_b` serverless warehouse. The `notebooks/` folder from the template was therefore not created; the same logic is in `src/` and is run in the workspace by serverless Python job tasks (`jobs/run_task.py`).
* The Streamlit app (`app/`) and Lakeview dashboard are deployed by the bundle. The app's Runs tab was confirmed working in the browser after OAuth consent (KPIs, reconciliation and replay rows matched the tables). The Quarantine, Anomalies and Incidents tabs and the approval button were not independently confirmed by the developer; their queries run against the same tables as the dashboard.
* CSV is read positionally (`header=false`, all strings) and mapped through the header row; fields containing commas/quotes are not supported by that mapping (synthetic data has none).
* Shipment attribute updates are not versioned. A shipment revised after a snapshot's knowledge cutoff is flagged `SHIPMENT_REVISED_AFTER_CUTOFF` but current attribute values are used. The test data contains no shipment revisions, so this path is **untested**.
* Events that reference a shipment not yet known are quarantined as `ORPHAN_SHIPMENT`; they are not automatically re-evaluated when the shipment arrives later (replaying the batch would).
* Event conflicts (same `event_id`, different payload) are ignored by the insert-only MERGE (first write wins); not separately reported.
* `lateness_hours` is computed for every event (availability minus event time); only `is_late` marks late arrivals.
* Anomaly validation uses 3 injected extreme delays on a 150-shipment synthetic set; precision/recall of 1.0 there says nothing about real-world calibration.
* `ai_gen` output quality is modest (e.g. generic next actions). Calls used per full run: 2 (B002, B004 incidents); cap `ai.max_calls_total` = 5.
* Serverless tasks run `jobs/run_task.py` via exec(): `__file__` is undefined there (handled), workspace folders are read-only for `__pycache__` (bytecode writing disabled), and a `SystemExit(0)` counts as failure (only non-zero exits are raised).
* Final dry run in the workspace (job run 757950143060875, `clean_start=true`): all 12 tasks SUCCESS, including `validate_tests` (9 passed, recorded in `raja_b.monitoring.test_results`). An earlier run's test task failed only on a wrapper bug (fixed). B004 is the expected, audited FAILED batch (task exits 0). Resulting history: 6 pipeline runs, 1 failed (controlled), 2 replays of B001 (one from the replay task, one from the replay test).
