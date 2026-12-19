import json, sys, uuid
from datetime import datetime, timezone
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from sql_client import execute, scalar   # noqa: E402

EVIDENCE = ROOT / "evidence" / "test_results.json"
RUN_ID = str(uuid.uuid4())

def n(sql, p=None): return int(scalar(sql, p) or 0)

def record(name, evidence, status="PASS"):
    """Persist evidence of an executed test (workspace table + local json)."""
    execute("INSERT INTO raja_b.monitoring.test_results VALUES (:r,:n,:s,:e,current_timestamp())",
            {"r": RUN_ID, "n": name, "s": status, "e": json.dumps(evidence, default=str)[:60000]})
    try:   # local JSON copy is best-effort (bundle folders in the workspace may be read-only); the table row above is the system of record
        data = json.loads(EVIDENCE.read_text()) if EVIDENCE.exists() else {}
        data[name] = {"status": status, "evidence": evidence, "executed_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
        EVIDENCE.write_text(json.dumps(data, indent=2, default=str))
    except OSError:
        pass

def labels(): return json.loads((ROOT / "data" / "generated" / "injected_labels.json").read_text())
def manifest(): return json.loads((ROOT / "data" / "generated" / "batches.json").read_text())

SNAP_A = "asof=2026-12-12 00:00:00|kc=2026-12-12 00:00:00"
def digest(snap):
    r = execute("SELECT sha2(concat_ws(',', sort_array(collect_list(concat(shipment_id,':',feature_hash)))),256) d, count(*) n FROM raja_b.gold.shipment_features WHERE snapshot_id=:s", {"s": snap})[0]
    return r["d"], int(r["n"])
