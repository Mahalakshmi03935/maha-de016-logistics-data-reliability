# Demo script (5-7 min)
1. Problem: unreliable logistics feeds (dupes, bad values, late data, schema drift) silently corrupt features. Show architecture.md diagram.
2. `python src/pipeline.py run-all` (or show evidence/run_all_output.json). Inputs: shipments.csv + delivery_events.json in volume `raja_b.bronze.landing`.
3. Happy path B001: `SELECT * FROM raja_b.monitoring.v_layer_counts` (769 in = 769 accepted). Trace `E0042-1`: `raja_b.monitoring.v_traceability`.
4. Replay B001 (attempt 2): inserted 0, unchanged 769; Bronze keeps both attempts; Silver key counts unchanged.
5. B002 faults: `v_quarantine_summary` (15 rows, 13 rule/entity groups), each with reason + raw payload + source file. 6 late events retained (`v_freshness`).
6. B003 additive drift accepted (WARN); B004 incompatible drift FAILED safely: `v_quality_rule_failures`, `pipeline_errors`, 0 curated rows.
7. Point in time: snapshot `asof=2026-12-12` digest identical before/after late batch; hindsight snapshot would change 6 shipments (leakage avoided); later snapshot includes them.
8. Anomaly: `v_anomalies` shows 3 injected delays with baseline n, Q1/Q3, threshold, score, reason.
9. Incident: `v_recent_incidents` - AI summary grounded in `evidence_json`; fallback stored; approval simulated via `approval_audit`.
10. Limits: see implementation_notes.md.
