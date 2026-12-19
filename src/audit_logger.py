"""Writes run, error and data-quality evidence to raja_b.monitoring.* (parameterised statements only)."""
import uuid
from datetime import datetime, timezone
from sql_client import execute

def now(): return datetime.now(timezone.utc).replace(tzinfo=None).isoformat(timespec="microseconds")

def log_step(run_id, batch_id, attempt_no, is_replay, layer, step, status, started, ended=None, **m):
    ended = ended or now()
    dur = (datetime.fromisoformat(ended) - datetime.fromisoformat(started)).total_seconds()
    cols = ["source_count","valid_count","inserted_count","updated_count","unchanged_count","quarantined_count","duplicate_count","late_count"]
    execute("""INSERT INTO raja_b.monitoring.pipeline_runs VALUES
      (:run_id,:batch_id,CAST(:attempt AS INT),CAST(:replay AS BOOLEAN),:layer,:step,:status,CAST(:s AS TIMESTAMP),CAST(:e AS TIMESTAMP),CAST(:d AS DOUBLE),
       CAST(:c0 AS BIGINT),CAST(:c1 AS BIGINT),CAST(:c2 AS BIGINT),CAST(:c3 AS BIGINT),CAST(:c4 AS BIGINT),CAST(:c5 AS BIGINT),CAST(:c6 AS BIGINT),CAST(:c7 AS BIGINT),:ec,:em)""",
      {"run_id": run_id, "batch_id": batch_id, "attempt": attempt_no, "replay": str(is_replay).lower(), "layer": layer, "step": step,
       "status": status, "s": started, "e": ended, "d": round(dur, 3),
       **{f"c{i}": m.get(c) for i, c in enumerate(cols)}, "ec": m.get("error_code"), "em": (m.get("error_message") or None) and m["error_message"][:2000]})

def log_error(run_id, batch_id, layer, step, code, message, detail=None):
    execute("INSERT INTO raja_b.monitoring.pipeline_errors VALUES (:id,:r,:b,:l,:s,:c,:m,:d,CAST(:t AS TIMESTAMP))",
            {"id": str(uuid.uuid4()), "r": run_id, "b": batch_id, "l": layer, "s": step, "c": code, "m": message[:2000], "d": (detail or "")[:4000], "t": now()})

def log_dq(run_id, batch_id, layer, entity, rule, check_type, status, checked, failed, threshold=None, details=None, sample_keys=None):
    checked = int(checked or 0); failed = int(failed or 0)
    execute("""INSERT INTO raja_b.monitoring.data_quality_results VALUES
      (:r,:b,:l,:e,:rule,:ct,:st,CAST(:c AS BIGINT),CAST(:f AS BIGINT),CAST(:fr AS DOUBLE),CAST(:th AS DOUBLE),:d,:sk,CAST(:t AS TIMESTAMP))""",
      {"r": run_id, "b": batch_id, "l": layer, "e": entity, "rule": rule, "ct": check_type, "st": status, "c": checked, "f": failed,
       "fr": (failed / checked) if checked else 0.0, "th": threshold, "d": details, "sk": sample_keys, "t": now()})
