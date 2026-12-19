"""Reusable validation rules (as SQL fragments), schema gate and data-quality reporting."""
import json
from sql_client import CONFIG, execute
from audit_logger import log_dq

SHIP_RULES = [("MISSING_SHIPMENT_ID","completeness"),("MISSING_CARRIER","completeness"),("INVALID_CREATED_AT","type"),
              ("INVALID_PROMISED_AT","type"),("INVALID_WEIGHT","type/range"),("INVALID_SERVICE_LEVEL","allowed_values"),
              ("PROMISED_NOT_AFTER_CREATED","range"),("DUPLICATE_IN_BATCH","uniqueness")]
EVENT_RULES = [("PARSE_ERROR","schema/parse"),("MISSING_EVENT_ID","completeness"),("MISSING_SHIPMENT_ID","completeness"),
               ("INVALID_EVENT_TYPE","allowed_values"),("INVALID_EVENT_TIMESTAMP","type"),("FUTURE_EVENT","freshness"),
               ("ORPHAN_SHIPMENT","referential"),("DUPLICATE_IN_BATCH","uniqueness")]
RULES = {"shipment": SHIP_RULES, "event": EVENT_RULES}
STG = {"shipment": "raja_b.silver.stg_shipments_validated", "event": "raja_b.silver.stg_events_validated"}
TYPE_RULE = {"shipment": "INVALID_CREATED_AT", "event": "INVALID_EVENT_TIMESTAMP"}

def sql_list(vals):
    for v in vals:
        assert v.replace("_", "").isalnum(), v
    return ",".join(f"'{v}'" for v in vals)

def schema_gate(run_id, batch_id, entity, bronze_table, stg_rows_total, stg_type_failures):
    """Compare incoming schema with the registered schema. Only approved additive columns are tolerated.
    Returns (ok: bool, reasons: list[str]). Logs every finding to data_quality_results."""
    cfg = CONFIG["shipments" if entity == "shipment" else "events"]
    expected, approved = set(cfg["expected_columns"]), set(cfg["approved_additive_columns"])
    cond = "WHERE parse_ok" if entity == "event" else ""
    rows = execute(f"SELECT DISTINCT source_columns FROM {bronze_table} WHERE batch_id=:b AND attempt_id=:a" + (" AND parse_ok" if cond else ""),
                   {"b": batch_id, "a": run_id})
    observed = set()
    for r in rows:
        observed |= {c for c in (r["source_columns"] or "").split(",") if c}
    reasons, ok = [], True
    missing, extras = sorted(expected - observed), observed - expected
    unapproved, approved_seen = sorted(extras - approved), sorted(extras & approved)
    if rows and missing:
        ok = False; reasons.append(f"{entity}: required column(s) absent from source: {missing}")
    log_dq(run_id, batch_id, "silver", entity, "SCHEMA_REQUIRED_COLUMNS", "schema", "FAIL" if (rows and missing) else "PASS",
           len(expected), len(missing) if rows else 0, details=f"missing={missing}")
    if unapproved:
        ok = False; reasons.append(f"{entity}: unapproved additive column(s) {unapproved}")
    log_dq(run_id, batch_id, "silver", entity, "SCHEMA_UNAPPROVED_COLUMNS", "schema", "FAIL" if unapproved else "PASS",
           len(observed), len(unapproved), details=f"unapproved={unapproved}")
    log_dq(run_id, batch_id, "silver", entity, "SCHEMA_APPROVED_ADDITIVE", "schema", "WARN" if approved_seen else "PASS",
           len(observed), len(approved_seen), details=f"approved_additive_present={approved_seen}")
    thr = CONFIG["type_failure_batch_threshold"]; rate = (stg_type_failures / stg_rows_total) if stg_rows_total else 0
    bad = stg_rows_total > 0 and rate >= thr
    if bad:
        ok = False; reasons.append(f"{entity}: {TYPE_RULE[entity]} failed for {stg_type_failures}/{stg_rows_total} rows (>= {thr:.0%}) - incompatible type change")
    log_dq(run_id, batch_id, "silver", entity, "SCHEMA_TYPE_COMPATIBILITY", "schema", "FAIL" if bad else "PASS",
           stg_rows_total, stg_type_failures, threshold=thr, details=f"rule={TYPE_RULE[entity]}")
    return ok, reasons

def rule_counts(entity):
    rows = execute(f"""SELECT e.rule_code AS rule_code, count(*) AS n, array_join(slice(collect_list(coalesce(k,'<null>')),1,3),',') AS keys
                       FROM {STG[entity]} LATERAL VIEW explode(errors) v AS e GROUP BY e.rule_code""")
    return {r["rule_code"]: (int(r["n"]), r["keys"]) for r in rows}

def log_rule_results(run_id, batch_id, entity, source_count):
    counts = rule_counts(entity)
    for rule, ctype in RULES[entity]:
        n, keys = counts.get(rule, (0, None))
        log_dq(run_id, batch_id, "silver", entity, rule, ctype, "FAIL" if n else "PASS", source_count, n,
               details="rows routed to raja_b.silver.quarantine_records" if n else None, sample_keys=keys)
