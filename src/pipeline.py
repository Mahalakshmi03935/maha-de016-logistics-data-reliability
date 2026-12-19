"""DE-016 pipeline orchestrator (Bronze -> Silver -> audit). Gold/anomaly/incident are separate commands.

  python src/pipeline.py setup
  python src/pipeline.py run-batch B001            # (re-)running the same batch is a replay (new attempt, no duplicate curated keys)
  python src/pipeline.py gold --as-of "2026-12-12 00:00:00" [--knowledge-cutoff "..."]
"""
import argparse, json, re, sys, uuid
from pathlib import Path
from sql_client import CONFIG, ROOT, execute, scalar, run_script
import audit_logger as A, ingestion as I, transformations as X, quality_checks as Q, anomaly_scoring

DATA = ROOT / "data" / "generated"
BATCH_RE = re.compile(r"^[A-Za-z0-9_\-]+$")

def manifest():
    return json.loads((DATA / "batches.json").read_text())

def setup():
    run_script(ROOT / "sql" / "create_objects.sql")

def run_batch(batch_id):
    assert BATCH_RE.match(batch_id)
    m = manifest()[batch_id]
    run_id = str(uuid.uuid4())
    prior = int(scalar("SELECT count(*) FROM raja_b.monitoring.pipeline_runs WHERE batch_id=:b AND layer='pipeline'", {"b": batch_id}))
    attempt, replay = prior + 1, prior > 0
    ctx = (run_id, batch_id, attempt, replay)
    t_run = A.now(); summary = {"run_id": run_id, "batch_id": batch_id, "attempt": attempt, "replay": replay}
    try:
        # ---------------- BRONZE
        t = A.now()
        paths = I.upload_batch(batch_id, DATA)
        ship_n = I.ingest_shipments(paths["shipments.csv"], batch_id, run_id, m["available_at"])
        ev_n = I.ingest_events(paths["delivery_events.json"], batch_id, run_id, m["available_at"])
        exp_s = I.count_source_rows(DATA / batch_id / "shipments.csv", True); exp_e = I.count_source_rows(DATA / batch_id / "delivery_events.json", False)
        ok_b = (ship_n == exp_s and ev_n == exp_e)
        A.log_dq(*ctx[:2], "bronze", "shipment", "BRONZE_ROW_COUNT_VS_FILE", "reconciliation", "PASS" if ship_n == exp_s else "FAIL", exp_s, abs(exp_s - ship_n), details=f"file_rows={exp_s} bronze_rows={ship_n}")
        A.log_dq(*ctx[:2], "bronze", "event", "BRONZE_ROW_COUNT_VS_FILE", "reconciliation", "PASS" if ev_n == exp_e else "FAIL", exp_e, abs(exp_e - ev_n), details=f"file_rows={exp_e} bronze_rows={ev_n}")
        A.log_step(*ctx, "bronze", "ingest_shipments_and_events", "SUCCESS" if ok_b else "FAILED", t, source_count=ship_n + ev_n, inserted_count=ship_n + ev_n)
        summary["bronze"] = {"shipments": ship_n, "events": ev_n}
        if not ok_b:
            raise RuntimeError("Bronze row count does not match source file row count")

        # ---------------- SILVER: validate into staging (nothing curated yet)
        t = A.now()
        X.stage_shipments(batch_id, run_id); X.stage_events(batch_id, run_id, m["window_start"])
        stats = {}
        for ent in ("shipment", "event"):
            stg = Q.STG[ent]
            r = execute(f"SELECT count(*) n, sum(CASE WHEN size(errors)>0 THEN 1 ELSE 0 END) bad, sum(CASE WHEN size(errors)=0 THEN 1 ELSE 0 END) good, "
                        f"sum(CASE WHEN array_contains(transform(errors, x -> x.rule_code), '{Q.TYPE_RULE[ent]}') THEN 1 ELSE 0 END) tf, "
                        f"sum(CASE WHEN array_contains(transform(errors, x -> x.rule_code), 'DUPLICATE_IN_BATCH') THEN 1 ELSE 0 END) dups FROM {stg}")[0]
            stats[ent] = {k: int(v or 0) for k, v in r.items()}
        # schema gate (approved additive only; incompatible -> fail safely)
        gate_ok, reasons = True, []
        for ent, tbl in (("shipment", "raja_b.bronze.shipments_raw"), ("event", "raja_b.bronze.delivery_events_raw")):
            parsed = "AND parse_ok" if ent == "event" else ""   # type-change denominator = rows that parsed at all
            n_for_type = int(execute(f"SELECT count(*) c FROM {tbl} WHERE batch_id=:b AND attempt_id=:a {parsed}", {"b": batch_id, "a": run_id})[0]["c"])
            ok, rs = Q.schema_gate(run_id, batch_id, ent, tbl, n_for_type, stats[ent]["tf"])
            gate_ok &= ok; reasons += rs
        for ent in ("shipment", "event"):
            Q.log_rule_results(run_id, batch_id, ent, stats[ent]["n"])

        if not gate_ok:
            msg = "; ".join(reasons)
            for ent in ("shipment", "event"):
                X.quarantine(ent, run_id, batch_id, batch_rejected_reason=msg)
            A.log_error(run_id, batch_id, "silver", "schema_gate", "SCHEMA_INCOMPATIBLE", msg, json.dumps(stats))
            q = stats["shipment"]["n"] + stats["event"]["n"]
            A.log_step(*ctx, "silver", "schema_gate", "FAILED", t, source_count=q, valid_count=0, inserted_count=0, updated_count=0, unchanged_count=0,
                       quarantined_count=q, duplicate_count=stats["shipment"]["dups"] + stats["event"]["dups"], late_count=0, error_code="SCHEMA_INCOMPATIBLE", error_message=msg)
            A.log_step(*ctx, "pipeline", "run_batch", "FAILED", t_run, source_count=q, quarantined_count=q, error_code="SCHEMA_INCOMPATIBLE", error_message=msg)
            summary.update(status="FAILED", reason=msg); return summary

        # ---------------- SILVER: quarantine + idempotent MERGE
        res = {}
        for ent, merge in (("shipment", X.merge_shipments), ("event", X.merge_events)):
            X.quarantine(ent, run_id, batch_id)
            ms = merge()
            key, stg, tgt = ("shipment_id", Q.STG[ent], "raja_b.silver.shipments_clean") if ent == "shipment" else ("event_id", Q.STG[ent], "raja_b.silver.delivery_events_clean")
            skey = "k"
            present = int(scalar(f"SELECT count(*) FROM {stg} s JOIN {tgt} t ON t.{key} = s.{skey} WHERE size(s.errors)=0"))
            dupk = int(scalar(f"SELECT count(*) - count(DISTINCT {key}) FROM {tgt}"))
            st = stats[ent]; ins, upd = ms.get("num_inserted_rows", 0), ms.get("num_updated_rows", 0)
            unch = st["good"] - ins - upd
            late = int(scalar(f"SELECT count(*) FROM {stg} WHERE size(errors)=0 AND is_late")) if ent == "event" else 0
            A.log_dq(run_id, batch_id, "silver", ent, "SILVER_PRESENCE", "reconciliation", "PASS" if present == st["good"] else "FAIL", st["good"], st["good"] - present,
                     details="every valid staged row must exist in Silver")
            A.log_dq(run_id, batch_id, "silver", ent, "SILVER_KEY_UNIQUENESS", "uniqueness", "PASS" if dupk == 0 else "FAIL", 1, dupk, details=f"duplicate {key} rows in curated table")
            A.log_dq(run_id, batch_id, "silver", ent, "SOURCE_EQ_VALID_PLUS_QUARANTINED", "reconciliation", "PASS" if st["n"] == st["good"] + st["bad"] else "FAIL", st["n"], abs(st["n"] - st["good"] - st["bad"]),
                     details=f"source={st['n']} valid={st['good']} quarantined_rows={st['bad']}")
            if ent == "event":
                lh = execute(f"SELECT max(lateness_hours) mx FROM {stg} WHERE size(errors)=0 AND is_late")[0]["mx"]
                A.log_dq(run_id, batch_id, "silver", ent, "FRESHNESS_LATE_ARRIVAL", "freshness", "WARN" if late else "PASS", st["good"], late,
                         details=f"late-but-valid events retained and labelled; max lateness_hours={lh}")
            res[ent] = dict(source=st["n"], valid=st["good"], inserted=ins, updated=upd, unchanged=unch, quarantined=st["bad"], dups=st["dups"] + (unch if replay else 0), late=late, present=present)
            A.log_step(*ctx, "silver", f"validate_merge_{ent}s", "SUCCESS_WITH_QUARANTINE" if st["bad"] else "SUCCESS", t, source_count=st["n"], valid_count=st["good"],
                       inserted_count=ins, updated_count=upd, unchanged_count=unch, quarantined_count=st["bad"], duplicate_count=res[ent]["dups"], late_count=late)
        tot_q = sum(r["quarantined"] for r in res.values()); tot_src = sum(r["source"] for r in res.values())
        status = "SUCCESS_WITH_QUARANTINE" if tot_q else "SUCCESS"
        A.log_step(*ctx, "pipeline", "run_batch", status, t_run, source_count=tot_src, valid_count=sum(r["valid"] for r in res.values()),
                   inserted_count=sum(r["inserted"] for r in res.values()), updated_count=sum(r["updated"] for r in res.values()),
                   unchanged_count=sum(r["unchanged"] for r in res.values()), quarantined_count=tot_q,
                   duplicate_count=sum(r["dups"] for r in res.values()), late_count=res["event"]["late"])
        summary.update(status=status, silver=res); return summary
    except Exception as e:
        A.log_error(run_id, batch_id, "pipeline", "run_batch", type(e).__name__, str(e))
        A.log_step(*ctx, "pipeline", "run_batch", "FAILED", t_run, error_code=type(e).__name__, error_message=str(e))
        summary.update(status="FAILED", reason=str(e)); return summary

def gold(as_of, kc=None):
    t = A.now(); snap = X.build_gold(as_of, kc); anomaly_scoring.score(snap)
    n = scalar("SELECT count(*) FROM raja_b.gold.shipment_features WHERE snapshot_id=:s", {"s": snap})
    A.log_step(str(uuid.uuid4()), "-", 1, False, "gold", f"snapshot {snap}", "SUCCESS", t, source_count=int(n), inserted_count=int(n))
    return snap, int(n)

OBJECTS = ["bronze.shipments_raw","bronze.delivery_events_raw","silver.shipments_clean","silver.delivery_events_clean","silver.quarantine_records",
           "silver.stg_shipments_validated","silver.stg_events_validated","gold.shipment_features","gold.delivery_performance","gold.operational_risk",
           "monitoring.pipeline_runs","monitoring.data_quality_results","monitoring.pipeline_errors","monitoring.incident_explanations",
           "monitoring.approval_audit","monitoring.injected_labels","monitoring.test_results"]

def reset():
    """Drops ONLY this project's tables inside raja_b (not schemas, volume or anything else). Used for clean reproducible runs."""
    for o in OBJECTS: execute(f"DROP TABLE IF EXISTS raja_b.{o}")

def load_labels():
    lab = json.loads((DATA / "injected_labels.json").read_text()); rows = []
    for k in lab["extreme_delay_shipments"]: rows.append(("EXTREME_DELAY", k, "B001", "injected +150..170h delay"))
    for k in lab["late_event_ids"]: rows.append(("LATE_EVENT", k, "B002", "held back from B001, delivered in B002"))
    for rule, keys in lab["faults"].items():
        for k in keys: rows.append(("FAULT:" + rule, k, "B002", "injected fault"))
    for r in rows: execute("INSERT INTO raja_b.monitoring.injected_labels VALUES (:a,:b,:c,:d)", dict(zip("abcd", r)))

def run_all(with_ai=True):
    """Full scenario: B001 -> snapshot A -> replay B001 -> B002 (faults+late) -> B003 (approved drift) -> B004 (incompatible, fails) -> incidents."""
    import incident_intelligence as II
    setup(); load_labels(); out = {}
    out["B001"] = run_batch("B001"); out["snapshot_A"] = gold("2026-12-12 00:00:00")
    out["B001_replay"] = run_batch("B001")
    for b in ("B002", "B003", "B004"): out[b] = run_batch(b)
    out["snapshot_B"] = gold("2026-12-16 00:00:00")
    for b in ("B002", "B004"): out["incident_" + b] = II.explain(b, with_ai)
    run_script(ROOT / "sql" / "dashboard_queries.sql")      # dashboard views (need the tables to exist)
    return out

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("setup"); sp.add_parser("reset"); ra = sp.add_parser("run-all"); ra.add_argument("--no-ai", action="store_true"); r = sp.add_parser("run-batch"); r.add_argument("batch")
    g = sp.add_parser("gold"); g.add_argument("--as-of", required=True); g.add_argument("--knowledge-cutoff")
    a = ap.parse_args()
    if a.cmd == "setup": setup(); print("objects created")
    elif a.cmd == "reset": reset(); print("project tables dropped")
    elif a.cmd == "run-all": print(json.dumps(run_all(not a.no_ai), indent=1, default=str)[:6000])
    elif a.cmd == "run-batch": print(json.dumps(run_batch(a.batch), indent=1))
    elif a.cmd == "gold": print(gold(a.as_of, a.knowledge_cutoff))
