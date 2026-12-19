"""Test 2 (duplicate replay) and point-in-time / late-event tests (Test 5)."""
from _support import *
import pipeline, transformations as X

def _counts():
    return (n("SELECT count(*) FROM raja_b.silver.shipments_clean"), n("SELECT count(DISTINCT shipment_id) FROM raja_b.silver.shipments_clean"),
            n("SELECT count(*) FROM raja_b.silver.delivery_events_clean"), n("SELECT count(DISTINCT event_id) FROM raja_b.silver.delivery_events_clean"))

def test_duplicate_batch_replay_is_idempotent_and_audited():
    before = _counts(); bronze_before = n("SELECT count(*) FROM raja_b.bronze.delivery_events_raw WHERE batch_id='B001'")
    res = pipeline.run_batch("B001")
    after = _counts(); bronze_after = n("SELECT count(*) FROM raja_b.bronze.delivery_events_raw WHERE batch_id='B001'")
    assert res["status"] == "SUCCESS" and res["replay"] is True
    assert before == after and before[0] == before[1] and before[2] == before[3]
    assert res["silver"]["event"]["inserted"] == 0 and res["silver"]["shipment"]["inserted"] == 0
    assert bronze_after == bronze_before + manifest()['B001']['event_rows']   # Bronze deliberately keeps the replay attempt as evidence
    audit = execute("SELECT attempt_no, is_replay, status, inserted_count, unchanged_count FROM raja_b.monitoring.pipeline_runs WHERE batch_id='B001' AND layer='pipeline' ORDER BY started_at")
    assert len(audit) >= 3 and all(a["is_replay"] == "true" for a in audit[1:])
    record("T2_duplicate_replay", {"silver_counts_before(ship,distinct,ev,distinct)": before, "after": after, "bronze_events_before": bronze_before, "bronze_events_after": bronze_after,
                                    "replay_run": {"inserted": 0, "unchanged": res["silver"]["event"]["unchanged"] + res["silver"]["shipment"]["unchanged"]}, "audit_rows": audit,
                                    "guarantee": "idempotent curated writes keyed on shipment_id/event_id (at-least-once ingestion + MERGE); Bronze deliberately retains each attempt"})

def test_point_in_time_snapshot_reproducible_and_late_event_isolated():
    d0, n0 = digest(SNAP_A)                                   # snapshot built after B001, BEFORE late events (B002) existed
    pipeline.gold("2026-12-12 00:00:00")                      # rebuilt now: Silver already contains the 6 late events
    d1, n1 = digest(SNAP_A)
    pipeline.gold("2026-12-12 00:00:00")
    d2, _ = digest(SNAP_A)
    assert d0 == d1 == d2 and n0 == n1 == 150
    late_ids = labels()["late_event_ids"]
    in_a = n("SELECT count(*) FROM raja_b.silver.delivery_events_clean e WHERE event_id IN (" + ",".join(f"'{i}'" for i in late_ids) + ") AND is_late")
    assert in_a == 6
    # hindsight snapshot (knowledge cutoff after the late batch) shows what leakage would have done to the historical snapshot
    hs = pipeline.gold("2026-12-12 00:00:00", "2026-12-17 00:00:00")[0]
    changed = n("""SELECT count(*) FROM raja_b.gold.shipment_features a JOIN raja_b.gold.shipment_features b USING (shipment_id)
                   WHERE a.snapshot_id=:a AND b.snapshot_id=:b AND a.feature_hash <> b.feature_hash""", {"a": SNAP_A, "b": hs})
    assert changed == 6
    later = pipeline.gold("2026-12-16 00:00:00")[0]
    delivered_late = n("""SELECT count(*) FROM raja_b.gold.shipment_features WHERE snapshot_id=:s AND is_delivered AND shipment_id IN
                          (SELECT shipment_id FROM raja_b.silver.delivery_events_clean WHERE is_late)""", {"s": later})
    undelivered_in_a = n("""SELECT count(*) FROM raja_b.gold.shipment_features WHERE snapshot_id=:s AND NOT is_delivered AND shipment_id IN
                            (SELECT shipment_id FROM raja_b.silver.delivery_events_clean WHERE is_late)""", {"s": SNAP_A})
    assert delivered_late == 6 and undelivered_in_a == 6
    meta = execute("SELECT as_of_timestamp, knowledge_cutoff, min(feature_generated_at) g FROM raja_b.gold.shipment_features WHERE snapshot_id=:s GROUP BY ALL", {"s": SNAP_A})
    record("T5_late_event_and_point_in_time", {"snapshot_A": SNAP_A, "digest_before_late_batch": d0, "digest_after_late_batch_rebuild_1": d1, "digest_rebuild_2": d2, "rows": n0,
        "late_events_retained_and_labelled": in_a, "hindsight_snapshot_rows_that_would_change": changed, "late_shipments_undelivered_in_snapshot_A": undelivered_in_a,
        "late_shipments_delivered_in_later_snapshot_" + later: delivered_late, "snapshot_A_metadata": meta,
        "rule": "visible iff event_time <= as_of AND available_at <= knowledge_cutoff"})
