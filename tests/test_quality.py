"""Test 1 (happy path), Test 3 (invalid records) and reconciliation."""
from _support import *

def test_happy_path_b001_traverses_all_layers():
    m = manifest()["B001"]
    b_s = n("SELECT count(DISTINCT bronze_row_id) FROM raja_b.bronze.shipments_raw WHERE batch_id='B001'")
    b_e = n("SELECT count(DISTINCT bronze_row_id) FROM raja_b.bronze.delivery_events_raw WHERE batch_id='B001'")
    s_s = n("SELECT count(*) FROM raja_b.silver.shipments_clean WHERE first_batch_id='B001'")
    s_e = n("SELECT count(*) FROM raja_b.silver.delivery_events_clean WHERE batch_id='B001'")
    g = n("SELECT count(*) FROM raja_b.gold.shipment_features WHERE snapshot_id=:s", {"s": SNAP_A})
    nulls = n("SELECT count(*) FROM raja_b.gold.shipment_features WHERE snapshot_id=:s AND (as_of_timestamp IS NULL OR knowledge_cutoff IS NULL OR feature_generated_at IS NULL OR feature_hash IS NULL)", {"s": SNAP_A})
    q = n("SELECT count(*) FROM raja_b.silver.quarantine_records WHERE batch_id='B001'")
    assert (b_s, b_e) == (m["shipment_rows"], m["event_rows"]) and (s_s, s_e) == (b_s, b_e) and g == 150 and nulls == 0 and q == 0
    trace = execute("""SELECT e.event_id, e.bronze_row_id, b.source_file, b.attempt_id IS NOT NULL AS has_attempt, f.snapshot_id, f.shipment_id, f.latest_event_type
                       FROM raja_b.silver.delivery_events_clean e JOIN raja_b.bronze.delivery_events_raw b ON b.bronze_row_id = e.bronze_row_id
                       JOIN raja_b.gold.shipment_features f ON f.shipment_id = e.shipment_id AND f.snapshot_id = :s
                       WHERE e.event_id = 'E0042-1' LIMIT 1""", {"s": SNAP_A})
    assert trace, "traceability join returned nothing"
    record("T1_happy_path", {"bronze_shipments": b_s, "bronze_events": b_e, "silver_shipments": s_s, "silver_events": s_e, "gold_features": g, "quarantined": q, "trace_example": trace[0]})

def test_invalid_records_quarantined_with_reason_lineage_and_raw_evidence():
    f = labels()["faults"]
    got = {(r["entity"], r["rule_code"]): int(r["c"]) for r in execute("SELECT entity, rule_code, count(*) c FROM raja_b.silver.quarantine_records WHERE batch_id='B002' GROUP BY ALL")}
    expected = {("shipment","DUPLICATE_IN_BATCH"):1, ("shipment","MISSING_SHIPMENT_ID"):1, ("shipment","INVALID_CREATED_AT"):1, ("shipment","INVALID_WEIGHT"):2,
                ("shipment","INVALID_SERVICE_LEVEL"):1, ("event","DUPLICATE_IN_BATCH"):1, ("event","MISSING_EVENT_ID"):2, ("event","MISSING_SHIPMENT_ID"):1,
                ("event","INVALID_EVENT_TIMESTAMP"):1, ("event","INVALID_EVENT_TYPE"):1, ("event","ORPHAN_SHIPMENT"):1, ("event","FUTURE_EVENT"):1, ("event","PARSE_ERROR"):1}
    assert got == expected, (got, expected)
    bad = n("""SELECT count(*) FROM raja_b.silver.quarantine_records WHERE batch_id='B002' AND (rule_code IS NULL OR reason IS NULL OR source_file IS NULL OR bronze_row_id IS NULL OR raw_record IS NULL)""")
    orphan_lineage = n("""SELECT count(*) FROM raja_b.silver.quarantine_records q LEFT JOIN (SELECT bronze_row_id FROM raja_b.bronze.shipments_raw UNION SELECT bronze_row_id FROM raja_b.bronze.delivery_events_raw) b
                          USING (bronze_row_id) WHERE q.batch_id='B002' AND b.bronze_row_id IS NULL""")
    cont = n("SELECT count(*) FROM raja_b.silver.shipments_clean WHERE first_batch_id='B002'"), n("SELECT count(*) FROM raja_b.silver.delivery_events_clean WHERE batch_id='B002'")
    assert bad == 0 and orphan_lineage == 0 and cont == (20, 76)
    record("T3_invalid_records", {"quarantine_by_rule": {f"{k[0]}:{k[1]}": v for k, v in got.items()}, "rows_missing_reason_or_lineage": bad,
                                   "quarantine_rows_without_bronze_evidence": orphan_lineage, "valid_rows_continued(shipments,events)": cont})

def test_reconciliation_source_equals_valid_plus_quarantined():
    rows = execute("""SELECT batch_id, attempt_no, status, source_count, valid_count, quarantined_count FROM raja_b.monitoring.pipeline_runs WHERE layer='pipeline' ORDER BY started_at""")
    out = []
    for r in rows:
        s, v, q = int(r["source_count"] or 0), int(r["valid_count"] or 0), int(r["quarantined_count"] or 0)
        assert s == v + q, r
        out.append({**r, "reconciles": True})
    fails = n("SELECT count(*) FROM raja_b.monitoring.data_quality_results WHERE check_type='reconciliation' AND status='FAIL'")
    assert fails == 0
    record("T7_reconciliation", {"runs_checked": len(out), "reconciliation_check_failures": fails, "runs": out})
