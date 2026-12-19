"""Thin Databricks SQL warehouse client (statement execution API). No secrets handled here:
authentication comes from the Databricks CLI profile / environment of the caller."""
import json, os, re, time
from pathlib import Path
from string import Template
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem, StatementState

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "config" / "pipeline_config.json").read_text())
if os.environ.get("DE016_WAREHOUSE_ID"):          # bundle variable injected by the Job / App
    CONFIG["warehouse_id"] = os.environ["DE016_WAREHOUSE_ID"]

_w = None
def client():
    global _w
    if _w is None:
        # In a Databricks job/app the runtime identity is used; locally a CLI profile is used (env DE016_PROFILE, default 'diggibyte').
        in_ws = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION") or os.environ.get("DATABRICKS_CLIENT_ID") or os.environ.get("DATABRICKS_JOB_RUN_ID"))
        prof = os.environ.get("DE016_PROFILE")
        _w = WorkspaceClient() if (in_ws and not prof) else WorkspaceClient(profile=prof or "diggibyte")
    return _w

SAFE = re.compile(r"^[A-Za-z0-9_\-:./ ]*$")
def tmpl(sql: str, **kw) -> str:
    """Substitute ${name} with values that are validated as plain identifiers/paths/timestamps."""
    for k, v in kw.items():
        if not SAFE.match(str(v)):
            raise ValueError(f"unsafe template value for {k}: {v!r}")
    return Template(sql).substitute(**{k: str(v) for k, v in kw.items()})

def execute(sql: str, params: dict | None = None, timeout_s: int = 600):
    """Run one statement; return list of dict rows (all values are strings or None)."""
    w = client()
    plist = [StatementParameterListItem(name=k, value=None if v is None else str(v)) for k, v in (params or {}).items()] or None
    r = w.statement_execution.execute_statement(
        statement=sql, warehouse_id=CONFIG["warehouse_id"], wait_timeout="50s",
        on_wait_timeout=None, parameters=plist)
    t0 = time.time()
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.time() - t0 > timeout_s:
            w.statement_execution.cancel_execution(r.statement_id)
            raise TimeoutError("statement timed out")
        time.sleep(2)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        e = r.status.error
        raise RuntimeError(f"{e.error_code if e else r.status.state}: {e.message if e else ''}")
    if not r.manifest or not r.manifest.schema or not r.manifest.schema.columns:
        return []
    cols = [c.name for c in r.manifest.schema.columns]
    rows = []
    res = r.result
    while res is not None:
        rows += [dict(zip(cols, row)) for row in (res.data_array or [])]
        if getattr(res, "next_chunk_index", None) is None:
            break
        res = w.statement_execution.get_statement_result_chunk_n(r.statement_id, res.next_chunk_index)
    return rows

def scalar(sql, params=None):
    rows = execute(sql, params)
    return list(rows[0].values())[0] if rows else None

def run_script(path: Path):
    """Execute a .sql file whose statements are separated by ';' at end of line."""
    text = "\n".join(l for l in Path(path).read_text().splitlines() if not l.strip().startswith("--"))
    for stmt in [s.strip() for s in text.split(";\n") + [] if s.strip().rstrip(";")]:
        execute(stmt.rstrip(";"))
