"""Test 4 (schema drift), Test 6 (anomaly) and incident explanation evidence."""
from _support import *

def test_schema_drift_approved_additive_and_incompatible_failure():
    ok = {r["rule_code"]: r for r in execute("SELECT entity, rule_code, status, details FROM raja_b.monitoring.data_quality_results WHERE batch_id='B003' AND rule_code='SCHEMA_APPROVED_ADDITIVE'")}
    run3 = execute("SELECT status, inserted_count FROM raja_b.monitoring.pipeline_runs WHERE batch_id='B003' AND layer='pipeline'")[0]
    pf, dv = n("SELECT count(*) FROM raja_b.silver.shipments_clean WHERE priority_flag IS NOT NULL"), n("SELECT count(*) FROM raja_b.silver.delivery_events_clean WHERE device_id IS NOT NULL")
    assert run3["status"] == "SUCCESS" and pf == 10 and dv == 24
    run4 = execute("SELECT run_id, status, error_code, quarantined_count, inserted_count FROM raja_b.monitoring.pipeline_runs WHERE batch_id='B004' AND layer='pipeline'")[0]
    assert run4["status"] == "FAILED" and run4["error_code"] == "SCHEMA_INCOMPATIBLE"
    curated = n("SELECT count(*) FROM raja_b.silver.shipments_clean WHERE last_batch_id='B004' OR first_batch_id='B004'") + n("SELECT count(*) FROM raja_b.silver.delivery_events_clean WHERE batch_id='B004'")
    unacc = n("""SELECT count(*) FROM (SELECT bronze_row_id FROM raja_b.bronze.shipments_raw WHERE batch_id='B004' UNION ALL SELECT bronze_row_id FROM raja_b.bronze.delivery_events_raw WHERE batch_id='B004') b
                 LEFT ANTI JOIN raja_b.silver.quarantine_records q USING (bronze_row_id)""")
    errs = execute("SELECT error_code, error_message FROM raja_b.monitoring.pipeline_errors WHERE batch_id='B004'")
    fails = execute("SELECT entity, rule_code, failed_count, checked_count, details FROM raja_b.monitoring.data_quality_results WHERE batch_id='B004' AND status='FAIL' AND check_type='schema'")
    assert curated == 0 and unacc == 0 and errs and len(fails) == 2
    record("T4_schema_drift", {"B003_approved_additive": {"status": run3["status"], "priority_flag_rows": pf, "device_id_rows": dv, "logged": [ok[k]["details"] for k in ok]},
        "B004_incompatible": {"status": run4["status"], "curated_rows_written": curated, "bronze_rows_not_in_quarantine": unacc, "errors_logged": errs, "failed_schema_checks": fails}})

def test_anomaly_detection_validated_against_injected_labels():
    inj = set(labels()["extreme_delay_shipments"])
    rows = execute("SELECT shipment_id, metric_value, baseline_n, baseline_q1, baseline_q3, threshold, anomaly_score, anomaly_reason FROM raja_b.gold.operational_risk WHERE snapshot_id=:s AND is_anomaly", {"s": SNAP_A})
    det = {r["shipment_id"] for r in rows}
    tp, fp, fn = len(det & inj), len(det - inj), len(inj - det)
    assert tp == 3 and fp == 0 and fn == 0
    ns = execute("SELECT anomaly_status, count(*) c FROM raja_b.gold.operational_risk WHERE snapshot_id=:s GROUP BY 1", {"s": SNAP_A})
    record("T6_anomaly", {"method": "IQR heuristic: threshold=max(Q3+1.5*IQR, 24h); POC heuristic, not a calibrated model", "injected": sorted(inj), "detected": sorted(det),
                          "true_positives": tp, "false_positives": fp, "false_negatives": fn, "precision": tp / (tp + fp), "recall": tp / (tp + fn), "status_counts": ns, "detections": rows})

def test_insufficient_baseline_is_not_scored():
    import transformations as X, anomaly_scoring as AS
    # as_of 2026-12-04 with knowledge cutoff after B001: only a few shipments are delivered -> baseline n < 30
    snap = X.build_gold("2026-12-04 00:00:00", "2026-12-12 00:00:00"); AS.score(snap)
    r = execute("SELECT anomaly_status, max(baseline_n) n, count(*) c FROM raja_b.gold.operational_risk WHERE snapshot_id=:s GROUP BY 1", {"s": snap})
    total = sum(int(x["c"]) for x in r); delivered_scored = [x for x in r if x["anomaly_status"] in ("NORMAL", "ANOMALY")]
    nscored = [x for x in r if x["anomaly_status"] == "NOT_SCORED_INSUFFICIENT_BASELINE"]
    assert total > 0 and not delivered_scored and nscored and int(nscored[0]["n"]) < 30, r
    sc = n("SELECT count(*) FROM raja_b.gold.operational_risk WHERE snapshot_id=:s AND anomaly_score IS NOT NULL", {"s": snap})
    assert sc == 0
    record("T6b_insufficient_baseline", {"snapshot": snap, "statuses": r, "rows_with_fabricated_score": sc})

def test_incident_explanations_are_grounded_and_persisted():
    rows = execute("SELECT batch_id, ai_status, explanation_source, human_approval_required, length(final_explanation) L, evidence_json FROM raja_b.monitoring.incident_explanations ORDER BY created_at")
    assert {r["batch_id"] for r in rows} >= {"B002", "B004"} and all(r["human_approval_required"] == "true" for r in rows)
    ev = json.loads([r for r in rows if r["batch_id"] == "B004"][-1]["evidence_json"])
    run_id = execute("SELECT run_id FROM raja_b.monitoring.pipeline_runs WHERE batch_id='B004' AND layer='pipeline'")[0]["run_id"]
    assert ev["run"]["run_id"] == run_id and ev["pipeline_errors"]
    record("T8_incident_explanation", {"incidents": [{k: v for k, v in r.items() if k != "evidence_json"} for r in rows], "ai_function": "ai_gen", "fallback": "deterministic template stored in fallback_explanation"})
