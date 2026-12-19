"""DE-016 exception-review app (Streamlit on Databricks Apps).
Read-only investigation of runs, quarantine evidence, anomalies and incidents. The only write is an approval DECISION row in
raja_b.monitoring.approval_audit (simulated=true). The app never deletes or overwrites business data and never triggers a replay."""
import json, os, uuid
import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

st.set_page_config(page_title="DE-016 Pipeline Reliability", layout="wide")   # must be first Streamlit call
CFG = Config()
WH = os.getenv("DATABRICKS_WAREHOUSE_ID")

def _token():
    t = st.context.headers.get("x-forwarded-access-token")      # user authorization (on-behalf-of); queries run with the viewer's own UC permissions
    return t

@st.cache_resource(ttl=300)
def _conn(token):
    return sql.connect(server_hostname=CFG.host, http_path=f"/sql/1.0/warehouses/{WH}", access_token=token) if token else \
           sql.connect(server_hostname=CFG.host, http_path=f"/sql/1.0/warehouses/{WH}", credentials_provider=lambda: CFG.authenticate)

def q(query, params=None):
    with _conn(_token()).cursor() as c:
        c.execute(query, params or {})
        cols = [d[0] for d in c.description] if c.description else []
        return pd.DataFrame(c.fetchall(), columns=cols)

def user():
    return st.context.headers.get("x-forwarded-email", "local-user")

st.title("DE-016 Logistics Pipeline Reliability")
st.caption("Catalog raja_b · read-only investigation · AI text summarises supplied evidence only; causes are hypotheses · No automatic remediation")

tab_runs, tab_q, tab_a, tab_i = st.tabs(["Runs", "Quarantine evidence", "Anomalies", "Incidents & approval"])

with tab_runs:
    k = q("SELECT * FROM raja_b.monitoring.v_run_success_rate")
    if not k.empty:
        c = st.columns(4); r = k.iloc[0]
        c[0].metric("Runs", int(r["runs"])); c[1].metric("Failed (controlled)", int(r["failed_runs"]))
        c[2].metric("Completion rate", f"{float(r['completion_rate']):.1%}"); c[3].metric("Replay runs", int(r["replay_runs"]))
    st.subheader("Rows by run (input = accepted + quarantined)")
    st.dataframe(q("SELECT batch_id, attempt_no, status, input_rows, accepted_rows, accepted_new, accepted_already_present, quarantined_rows, duplicate_count FROM raja_b.monitoring.v_layer_counts ORDER BY batch_id, attempt_no"), use_container_width=True)
    st.subheader("Failed / warned quality checks")
    st.dataframe(q("SELECT batch_id, entity, rule_code, status, checked_count, failed_count, sample_keys, details FROM raja_b.monitoring.v_quality_rule_failures ORDER BY batch_id, entity"), use_container_width=True)

with tab_q:
    b = q("SELECT DISTINCT batch_id FROM raja_b.silver.quarantine_records ORDER BY 1")["batch_id"].tolist()
    sel = st.selectbox("Batch", b) if b else None
    if sel:
        st.dataframe(q("SELECT entity, rule_code, count(*) AS rows, min(reason) AS example_reason FROM raja_b.silver.quarantine_records WHERE batch_id = %(b)s GROUP BY entity, rule_code ORDER BY rows DESC", {"b": sel}), use_container_width=True)
        st.caption("Row-level evidence: lineage (source file, Bronze row id) and the raw record as received")
        st.dataframe(q("SELECT entity, rule_code, record_key, reason, source_file, bronze_row_id, raw_record FROM raja_b.silver.quarantine_records WHERE batch_id = %(b)s ORDER BY entity, rule_code LIMIT 200", {"b": sel}), use_container_width=True)

with tab_a:
    st.caption("POC IQR heuristic: threshold = max(Q3 + 1.5 x IQR, 24 h); not a calibrated model")
    st.dataframe(q("SELECT snapshot_id, shipment_id, delay_hours, baseline_n, baseline_q1, baseline_q3, threshold, anomaly_score, anomaly_reason FROM raja_b.monitoring.v_anomalies ORDER BY snapshot_id, anomaly_score DESC"), use_container_width=True)
    st.subheader("High-risk shipments")
    st.dataframe(q("SELECT snapshot_id, shipment_id, carrier_id, risk_score, risk_level, is_anomaly, is_overdue_undelivered, missing_event_indicator FROM raja_b.monitoring.v_high_risk_shipments ORDER BY snapshot_id, risk_score DESC"), use_container_width=True)

with tab_i:
    inc = q("SELECT incident_id, batch_id, created_at, ai_status, explanation_source, human_approval_required, final_explanation, fallback_explanation, evidence_json, proposed_action FROM raja_b.monitoring.incident_explanations ORDER BY created_at DESC")
    if inc.empty:
        st.info("No incidents recorded yet.")
    else:
        pick = st.selectbox("Incident", inc.apply(lambda r: f"{r['batch_id']} · {r['created_at']} · {r['explanation_source']}", axis=1).tolist())
        row = inc.iloc[inc.apply(lambda r: f"{r['batch_id']} · {r['created_at']} · {r['explanation_source']}", axis=1).tolist().index(pick)]
        st.markdown("**Explanation** (" + str(row["explanation_source"]) + ")"); st.write(row["final_explanation"])
        with st.expander("Deterministic fallback explanation"): st.text(row["fallback_explanation"])
        with st.expander("Evidence object supplied to the AI"): st.json(json.loads(row["evidence_json"]))
        st.markdown(f"**Proposed action:** {row['proposed_action']}")
        st.warning("Approving records a decision only (simulated). Any replay must be run separately by an operator; replay is idempotent.")
        note = st.text_input("Decision note", "")
        c1, c2 = st.columns(2)
        for label, col in (("APPROVED", c1), ("REJECTED", c2)):
            if col.button(f"Record {label.lower()} (simulated)", key=label):
                with _conn(_token()).cursor() as cur:
                    cur.execute("INSERT INTO raja_b.monitoring.approval_audit VALUES (%(i)s,%(inc)s,'REPLAY_BATCH',%(d)s,%(u)s,current_timestamp(),%(n)s,true)",
                                {"i": str(uuid.uuid4()), "inc": row["incident_id"], "d": label, "u": user(), "n": note or "simulated decision via app"})
                st.success(f"Recorded {label} for {row['batch_id']} in monitoring.approval_audit (simulated, no remediation executed).")
    st.subheader("Approval audit")
    st.dataframe(q("SELECT decided_at, incident_id, action, decision, decided_by, simulated, note FROM raja_b.monitoring.approval_audit ORDER BY decided_at DESC"), use_container_width=True)
