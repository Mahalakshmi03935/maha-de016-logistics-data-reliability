"""Entry point for Lakeflow Job tasks (serverless Python). Usage: run_task.py <command> [args...]
Commands: setup [clean_start] | batch <ID> | gold <as_of> [knowledge_cutoff] | incident <ID> | views | tests"""
import json, os, sys
sys.dont_write_bytecode = True   # workspace file folders are read-only for __pycache__
from pathlib import Path
# serverless executes this file via exec(), so __file__ may be undefined; the wrapper exposes the script path as `filename`
_here = globals().get("__file__") or globals().get("filename") or sys.argv[0]
ROOT = Path(_here).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src")); sys.path.insert(0, str(ROOT / "tests"))
os.environ.setdefault("DE016_WAREHOUSE_ID", "")
if not os.environ["DE016_WAREHOUSE_ID"]: del os.environ["DE016_WAREHOUSE_ID"]
import pipeline, incident_intelligence as II
from sql_client import run_script

def main(a):
    cmd = a[0]
    if cmd == "setup":
        if len(a) > 1 and a[1].lower() == "true": pipeline.reset()
        pipeline.setup(); pipeline.load_labels(); print("setup complete")
    elif cmd == "batch":
        r = pipeline.run_batch(a[1]); print(json.dumps(r, indent=1, default=str))
        if a[1] != "B004" and r["status"] == "FAILED": sys.exit(1)      # B004 is the controlled failure: a FAILED batch is the expected, audited outcome
    elif cmd == "gold": print(pipeline.gold(a[1], a[2] if len(a) > 2 else None))
    elif cmd == "incident": print(json.dumps(II.explain(a[1]), indent=1))
    elif cmd == "views": run_script(ROOT / "sql" / "dashboard_queries.sql"); print("views created")
    elif cmd == "tests":
        import pytest
        rc = int(pytest.main([str(ROOT / "tests"), "-q", "-p", "no:cacheprovider", "--no-header"]))
        if rc != 0: raise SystemExit(rc)      # (serverless treats even SystemExit(0) as a failure, so only exit on failure)
    else: raise SystemExit(f"unknown command {cmd}")

if __name__ == "__main__":
    main(sys.argv[1:])
