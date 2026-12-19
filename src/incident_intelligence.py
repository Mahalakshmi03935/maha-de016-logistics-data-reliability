"""Evidence-grounded incident explanation. AI only summarises structured evidence assembled from monitoring tables;
it never decides success/failure and never executes remediation. A deterministic template is always generated and used
if the AI call is disabled, fails, or returns unusable text. One AI call per incident (budget control)."""
import argparse, json, uuid
from sql_client import CONFIG, execute, scalar
from audit_logger import now

def build_evidence(batch_id):
    run = execute("""SELECT run_id, attempt_no, status, source_count, valid_count, inserted_count, quarantined_count, duplicate_count, late_count, error_code, error_message
                     FROM raja_b.monitoring.pipeline_runs WHERE batch_id=:b AND layer='pipeline' ORDER BY started_at DESC LIMIT 1""", {"b": batch_id})[0]
    rid = run["run_id"]
    fails = execute("""SELECT entity, rule_code, check_type, failed_count, checked_count, details, sample_keys FROM raja_b.monitoring.data_quality_results
                       WHERE run_id=:r AND status='FAIL' ORDER BY failed_count DESC LIMIT 12""", {"r": rid})
    errs = execute("SELECT layer, step, error_code, error_message FROM raja_b.monitoring.pipeline_errors WHERE run_id=:r", {"r": rid})
    prev = execute("SELECT attempt_no, status FROM raja_b.monitoring.pipeline_runs WHERE batch_id=:b AND layer='pipeline' ORDER BY started_at", {"b": batch_id})
    keys = execute("""SELECT rule_code, collect_list(record_key) k FROM (SELECT rule_code, coalesce(record_key,'<null>') record_key FROM raja_b.silver.quarantine_records
                      WHERE run_id=:r LIMIT 200) GROUP BY rule_code""", {"r": rid})
    return {"batch_id": batch_id, "run": run, "failed_quality_checks": fails, "pipeline_errors": errs,
            "attempt_history": prev, "sample_affected_keys_by_rule": {r["rule_code"]: json.loads(r["k"])[:3] if r["k"].startswith("[") else r["k"] for r in keys},
            "retry_status": f"{len(prev)} attempt(s) recorded; latest status {run['status']}"}

def fallback_text(ev):
    r = ev["run"]; failed = r["status"] == "FAILED"
    lines = [f"Incident summary: batch {ev['batch_id']} (run {r['run_id']}, attempt {r['attempt_no']}) finished with status {r['status']}. "
             f"{r['quarantined_count']} of {r['source_count']} source rows were quarantined; {r['inserted_count'] or 0} curated rows inserted."]
    lines.append("Evidence: " + ("; ".join(f"{f['entity']}/{f['rule_code']} failed {f['failed_count']}/{f['checked_count']} ({f['details'] or f['check_type']})" for f in ev["failed_quality_checks"]) or "no failed checks recorded"))
    if ev["pipeline_errors"]:
        lines.append("Recorded errors: " + "; ".join(f"{e['error_code']}: {e['error_message']}" for e in ev["pipeline_errors"]))
    lines.append("Likely cause (HYPOTHESIS, not proven): an upstream producer changed the source schema/types or emitted malformed records; confirm with the data owner." if failed
                 else "Likely cause (HYPOTHESIS, not proven): upstream producer data-quality defects in the listed rules; confirm with the data owner.")
    lines.append("Recommended next action: inspect quarantined rows by rule code, correct the source or the approved-schema registry, then replay the batch (replay is idempotent). No automated remediation was executed.")
    lines.append("Human approval required: yes - any replay/remediation must be approved by an operator.")
    return "\n".join(lines)

def ai_explain(ev):
    prompt = ("You are a data-pipeline incident analyst. Using ONLY the JSON evidence below, write: (1) Incident summary, (2) Evidence cited "
              "(quote field names/values), (3) Likely cause - label it HYPOTHESIS if not proven by the evidence, (4) Recommended next action "
              "(non-destructive only), (5) Whether human approval is required. Do not invent facts. Max 180 words.\n\nEVIDENCE:\n" + json.dumps(ev, default=str))
    out = scalar(f"SELECT {CONFIG['ai']['function']}(:p)", {"p": prompt})
    return prompt, out

def explain(batch_id, use_ai=True):
    used = int(scalar("SELECT count(*) FROM raja_b.monitoring.incident_explanations WHERE ai_status='SUCCESS'") or 0)
    ev = build_evidence(batch_id); fb = fallback_text(ev)
    r = ev["run"]; rate = int(r["quarantined_count"] or 0) / max(int(r["source_count"] or 1), 1)
    approval = r["status"] == "FAILED" or rate >= 0.05
    prompt, out, st, src = None, None, "SKIPPED", "DETERMINISTIC_FALLBACK"
    if use_ai and CONFIG["ai"]["enabled"] and used < CONFIG["ai"]["max_calls_total"]:
        try:
            prompt, out = ai_explain(ev)
            if out and len(out.strip()) > 80: st, src = "SUCCESS", "AI_ai_gen"
            else: st = "UNUSABLE_OUTPUT"
        except Exception as e:
            st, out = "FAILED", str(e)[:500]
    final = out if src == "AI_ai_gen" else fb
    execute("""INSERT INTO raja_b.monitoring.incident_explanations VALUES (:i,:r,:b,CAST(:t AS TIMESTAMP),:ev,:p,:fn,:st,:out,:fb,:fin,:src,CAST(:ap AS BOOLEAN),:act)""",
            {"i": str(uuid.uuid4()), "r": r["run_id"], "b": batch_id, "t": now(), "ev": json.dumps(ev, default=str), "p": prompt, "fn": CONFIG["ai"]["function"],
             "st": st, "out": out, "fb": fb, "fin": final, "src": src, "ap": str(approval).lower(),
             "act": "Review quarantine evidence; fix source/schema registry; replay batch after human approval (simulated approval recorded in approval_audit). No automatic deletion/overwrite."})
    return {"batch_id": batch_id, "ai_status": st, "source": src, "approval_required": approval, "explanation": final}

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--batch", required=True); ap.add_argument("--no-ai", action="store_true")
    print(json.dumps(explain(ap.parse_args().batch, not ap.parse_args().no_ai), indent=1))

def simulate_approval(incident_id, decision="APPROVED", decided_by="team_lead_simulated", note="Simulated approval - no remediation executed"):
    """Records an approval decision only. Never deletes/overwrites data; replay is a separate, idempotent, operator-run command."""
    execute("INSERT INTO raja_b.monitoring.approval_audit VALUES (:i,:inc,'REPLAY_BATCH',:d,:by,current_timestamp(),:n,true)",
            {"i": str(uuid.uuid4()), "inc": incident_id, "d": decision, "by": decided_by, "n": note})
