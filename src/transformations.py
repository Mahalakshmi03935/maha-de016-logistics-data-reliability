"""Silver validation/merge and Gold point-in-time feature SQL.

Point-in-time rule (documented in docs/architecture.md):
  a record is visible to a snapshot iff   event_time <= as_of_timestamp   AND   available_at <= knowledge_cutoff
  (knowledge_cutoff defaults to as_of_timestamp). available_at = logical time the batch became available to the platform
  (batch manifest); ingested_at (wall clock) is kept separately as lineage evidence.
"""
from string import Template
from sql_client import CONFIG, execute
from quality_checks import sql_list

def T(sql, **kw):
    base = dict(TS=CONFIG["timestamp_format"], SERVICES=sql_list(CONFIG["allowed_service_levels"]),
                TYPES=sql_list(CONFIG["allowed_event_types"]), WMIN=CONFIG["weight_range_kg"][0], WMAX=CONFIG["weight_range_kg"][1])
    return Template(sql).substitute(**base, **kw)

def S(name, rule, cond, reason):
    return f"CASE WHEN {cond} THEN named_struct('rule_code','{rule}','reason',{reason}) END"

# ----------------------------------------------------------------- Silver: staging (validation)
def stage_shipments(batch_id, run_id):
    errs = ",\n".join([
        S("", "MISSING_SHIPMENT_ID", "k IS NULL", "'shipment_id is null or blank'"),
        S("", "MISSING_CARRIER", "nullif(trim(carrier_id),'') IS NULL", "'carrier_id is null or blank'"),
        S("", "INVALID_CREATED_AT", "created_ts IS NULL", "concat('shipment_created_at is not a valid timestamp: ', coalesce(shipment_created_at,'NULL'))"),
        S("", "INVALID_PROMISED_AT", "promised_ts IS NULL", "concat('promised_delivery_at is not a valid timestamp: ', coalesce(promised_delivery_at,'NULL'))"),
        S("", "INVALID_WEIGHT", "weight IS NULL OR weight < ${WMIN} OR weight > ${WMAX}", "concat('declared_weight_kg invalid or out of range: ', coalesce(declared_weight_kg,'NULL'))"),
        S("", "INVALID_SERVICE_LEVEL", "coalesce(upper(trim(service_level)) NOT IN (${SERVICES}), true)", "concat('service_level not allowed: ', coalesce(service_level,'NULL'))"),
        S("", "PROMISED_NOT_AFTER_CREATED", "created_ts IS NOT NULL AND promised_ts IS NOT NULL AND promised_ts <= created_ts", "'promised_delivery_at must be after shipment_created_at'"),
    ])
    execute(T(f"""
    CREATE OR REPLACE TABLE raja_b.silver.stg_shipments_validated AS
    WITH t AS (
      SELECT b.*, nullif(trim(shipment_id),'') AS k,
             try_to_timestamp(shipment_created_at,'${{TS}}') AS created_ts, try_to_timestamp(promised_delivery_at,'${{TS}}') AS promised_ts,
             try_cast(declared_weight_kg AS DOUBLE) AS weight, nullif(trim(get_json_object(extra_columns,'$$.priority_flag')),'') AS priority_flag_v
      FROM raja_b.bronze.shipments_raw b WHERE batch_id = :batch_id AND attempt_id = :attempt_id),
    e AS (SELECT t.*, filter(array(
    {errs}), x -> x IS NOT NULL) AS errors0 FROM t),
    d AS (SELECT e.*, row_number() OVER (PARTITION BY CASE WHEN size(errors0)=0 THEN k END ORDER BY bronze_row_id) AS rn FROM e)
    SELECT d.*, CASE WHEN size(errors0)=0 AND rn>1
        THEN array(named_struct('rule_code','DUPLICATE_IN_BATCH','reason',concat('shipment_id ',k,' appears more than once in the batch; first occurrence kept')))
        ELSE errors0 END AS errors
    FROM d"""), {"batch_id": batch_id, "attempt_id": run_id})

def stage_events(batch_id, run_id, window_start):
    errs = ",\n".join([
        S("", "PARSE_ERROR", "NOT parse_ok", "'raw line is not a parseable JSON object'"),
        S("", "MISSING_EVENT_ID", "parse_ok AND k IS NULL", "'event_id is null or blank'"),
        S("", "MISSING_SHIPMENT_ID", "parse_ok AND sid IS NULL", "'shipment_id is null or blank'"),
        S("", "INVALID_EVENT_TYPE", "parse_ok AND coalesce(et NOT IN (${TYPES}), true)", "concat('event_type not allowed: ', coalesce(event_type,'NULL'))"),
        S("", "INVALID_EVENT_TIMESTAMP", "parse_ok AND ets IS NULL", "concat('event_timestamp is not a valid timestamp: ', coalesce(event_timestamp,'NULL'))"),
        S("", "FUTURE_EVENT", "ets IS NOT NULL AND ets > available_at", "'event_timestamp is later than the batch availability time'"),
        S("", "ORPHAN_SHIPMENT", "parse_ok AND sid IS NOT NULL AND ref_sid IS NULL", "concat('shipment_id not found in silver.shipments_clean or this batch: ', sid)"),
    ])
    execute(T(f"""
    CREATE OR REPLACE TABLE raja_b.silver.stg_events_validated AS
    WITH known AS (SELECT shipment_id FROM raja_b.silver.shipments_clean
                   UNION SELECT k FROM raja_b.silver.stg_shipments_validated WHERE size(errors)=0),
    t AS (
      SELECT b.*, nullif(trim(b.event_id),'') AS k, nullif(trim(b.shipment_id),'') AS sid, upper(trim(b.event_type)) AS et,
             try_to_timestamp(b.event_timestamp,'${{TS}}') AS ets, nullif(trim(get_json_object(b.extra_columns,'$$.device_id')),'') AS device_id_v,
             kn.shipment_id AS ref_sid
      FROM raja_b.bronze.delivery_events_raw b LEFT JOIN known kn ON kn.shipment_id = nullif(trim(b.shipment_id),'')
      WHERE b.batch_id = :batch_id AND b.attempt_id = :attempt_id),
    e AS (SELECT t.*, filter(array(
    {errs}), x -> x IS NOT NULL) AS errors0 FROM t),
    d AS (SELECT e.*, row_number() OVER (PARTITION BY CASE WHEN size(errors0)=0 THEN k END ORDER BY bronze_row_id) AS rn FROM e)
    SELECT d.*, CASE WHEN size(errors0)=0 AND rn>1
        THEN array(named_struct('rule_code','DUPLICATE_IN_BATCH','reason',concat('event_id ',k,' appears more than once in the batch; first occurrence kept')))
        ELSE errors0 END AS errors,
        (ets IS NOT NULL AND ets < CAST(:window_start AS TIMESTAMP)) AS is_late,
        round((unix_timestamp(available_at) - unix_timestamp(ets)) / 3600.0, 2) AS lateness_hours
    FROM d"""), {"batch_id": batch_id, "attempt_id": run_id, "window_start": window_start})

# ----------------------------------------------------------------- Silver: quarantine + merges
def quarantine(entity, run_id, batch_id, batch_rejected_reason=None):
    stg = {"shipment": "raja_b.silver.stg_shipments_validated", "event": "raja_b.silver.stg_events_validated"}[entity]
    raw = "raw_record" if entity == "shipment" else "raw_payload"
    # row-level rule failures
    execute(f"""
    MERGE INTO raja_b.silver.quarantine_records q USING (
      SELECT sha2(concat_ws('|', bronze_row_id, e.rule_code), 256) AS quarantine_id, :entity AS entity, batch_id, :run_id AS run_id,
             bronze_row_id, source_file, k AS record_key, e.rule_code AS rule_code, e.reason AS reason, {raw} AS raw_record,
             ingested_at, current_timestamp() AS quarantined_at
      FROM {stg} LATERAL VIEW explode(errors) v AS e) s
    ON q.quarantine_id = s.quarantine_id WHEN NOT MATCHED THEN INSERT *""", {"entity": entity, "run_id": run_id})
    if batch_rejected_reason:   # whole batch refused by the schema gate: every otherwise-valid row is accounted for as well
        execute(f"""
        MERGE INTO raja_b.silver.quarantine_records q USING (
          SELECT sha2(concat_ws('|', bronze_row_id, 'BATCH_SCHEMA_INCOMPATIBLE'), 256) AS quarantine_id, :entity AS entity, batch_id, :run_id AS run_id,
                 bronze_row_id, source_file, k AS record_key, 'BATCH_SCHEMA_INCOMPATIBLE' AS rule_code, :reason AS reason, {raw} AS raw_record,
                 ingested_at, current_timestamp() AS quarantined_at
          FROM {stg} WHERE size(errors) = 0) s
        ON q.quarantine_id = s.quarantine_id WHEN NOT MATCHED THEN INSERT *""",
        {"entity": entity, "run_id": run_id, "reason": batch_rejected_reason[:900]})

def merge_shipments():
    r = execute("""
    MERGE INTO raja_b.silver.shipments_clean t USING (
      SELECT k AS shipment_id, trim(origin) AS origin, trim(destination) AS destination, created_ts AS shipment_created_at,
             promised_ts AS promised_delivery_at, trim(carrier_id) AS carrier_id, upper(trim(service_level)) AS service_level,
             weight AS declared_weight_kg, priority_flag_v AS priority_flag,
             (unix_timestamp(promised_ts) - unix_timestamp(created_ts)) / 3600.0 AS planned_transit_hours,
             sha2(concat_ws('|', k, origin, destination, created_ts, promised_ts, carrier_id, upper(trim(service_level)), weight, coalesce(priority_flag_v,'')), 256) AS record_hash,
             batch_id AS first_batch_id, batch_id AS last_batch_id, available_at, available_at AS last_available_at,
             bronze_row_id, source_file, current_timestamp() AS processed_at
      FROM raja_b.silver.stg_shipments_validated WHERE size(errors) = 0) s
    ON t.shipment_id = s.shipment_id
    WHEN MATCHED AND s.record_hash <> t.record_hash AND s.last_available_at >= t.last_available_at THEN UPDATE SET
      origin=s.origin, destination=s.destination, shipment_created_at=s.shipment_created_at, promised_delivery_at=s.promised_delivery_at,
      carrier_id=s.carrier_id, service_level=s.service_level, declared_weight_kg=s.declared_weight_kg, priority_flag=s.priority_flag,
      planned_transit_hours=s.planned_transit_hours, record_hash=s.record_hash, last_batch_id=s.last_batch_id,
      last_available_at=s.last_available_at, bronze_row_id=s.bronze_row_id, source_file=s.source_file, processed_at=s.processed_at
    WHEN NOT MATCHED THEN INSERT *""")
    return {k: int(v) for k, v in r[0].items()}

def merge_events():
    r = execute("""
    MERGE INTO raja_b.silver.delivery_events_clean t USING (
      SELECT k AS event_id, sid AS shipment_id, et AS event_type, ets AS event_timestamp, trim(event_location) AS event_location,
             trim(source_system) AS source_system, device_id_v AS device_id, batch_id, available_at, is_late, lateness_hours,
             bronze_row_id, source_file, ingested_at, current_timestamp() AS processed_at
      FROM raja_b.silver.stg_events_validated WHERE size(errors) = 0) s
    ON t.event_id = s.event_id
    WHEN NOT MATCHED THEN INSERT *""")
    return {k: int(v) for k, v in r[0].items()}

# ----------------------------------------------------------------- Gold: point-in-time features
FEATURES_SQL = """
MERGE INTO raja_b.gold.shipment_features t USING (
  WITH sh AS (SELECT * FROM raja_b.silver.shipments_clean
              WHERE shipment_created_at <= CAST(:as_of AS TIMESTAMP) AND available_at <= CAST(:kc AS TIMESTAMP)),
  ev AS (SELECT * FROM raja_b.silver.delivery_events_clean
         WHERE event_timestamp <= CAST(:as_of AS TIMESTAMP) AND available_at <= CAST(:kc AS TIMESTAMP)),
  agg AS (SELECT shipment_id, count(*) AS event_count,
            max_by(event_type, struct(event_timestamp, event_id)) AS latest_event_type,
            max_by(event_location, struct(event_timestamp, event_id)) AS latest_event_location,
            max(event_timestamp) AS latest_event_ts,
            max(CASE WHEN event_type='DELIVERED' THEN event_timestamp END) AS delivered_at,
            max(CASE WHEN event_type='PICKED_UP' THEN 1 ELSE 0 END) AS has_pickup,
            sum(CASE WHEN is_late THEN 1 ELSE 0 END) AS late_event_count,
            array_sort(collect_set(batch_id)) AS ev_batches
          FROM ev GROUP BY shipment_id),
  f AS (SELECT sh.shipment_id, sh.origin, sh.destination, sh.carrier_id, sh.service_level,
          coalesce(a.event_count,0) AS event_count, a.latest_event_type, a.latest_event_location, a.latest_event_ts,
          round((unix_timestamp(CAST(:as_of AS TIMESTAMP)) - unix_timestamp(a.latest_event_ts))/3600.0, 2) AS hours_since_last_event,
          sh.planned_transit_hours,
          round((unix_timestamp(coalesce(a.delivered_at, CAST(:as_of AS TIMESTAMP))) - unix_timestamp(sh.shipment_created_at))/3600.0, 2) AS observed_elapsed_hours,
          a.delivered_at IS NOT NULL AS is_delivered, a.delivered_at,
          CASE WHEN a.delivered_at IS NOT NULL THEN round((unix_timestamp(a.delivered_at) - unix_timestamp(sh.promised_delivery_at))/3600.0, 2) END AS delay_hours,
          (a.delivered_at IS NOT NULL AND a.delivered_at > sh.promised_delivery_at) AS is_late_delivery,
          (a.delivered_at IS NULL AND CAST(:as_of AS TIMESTAMP) > sh.promised_delivery_at) AS is_overdue_undelivered,
          (coalesce(a.has_pickup,0)=0 OR (a.delivered_at IS NOT NULL AND coalesce(a.event_count,0) < 3)) AS missing_event_indicator,
          coalesce(a.late_event_count,0) AS late_event_count,
          sh.last_available_at > CAST(:kc AS TIMESTAMP) AS shipment_revised_after_cutoff,
          array_sort(array_distinct(concat(array(sh.first_batch_id), coalesce(a.ev_batches, array())))) AS source_batch_ids
        FROM sh LEFT JOIN agg a ON a.shipment_id = sh.shipment_id)
  SELECT :snap AS snapshot_id, CAST(:as_of AS TIMESTAMP) AS as_of_timestamp, CAST(:kc AS TIMESTAMP) AS knowledge_cutoff,
         current_timestamp() AS feature_generated_at, f.shipment_id, f.origin, f.destination, f.carrier_id, f.service_level,
         f.event_count, f.latest_event_type, f.latest_event_location, f.latest_event_ts, f.hours_since_last_event,
         f.planned_transit_hours, f.observed_elapsed_hours, f.is_delivered, f.delivered_at, f.delay_hours, f.is_late_delivery,
         f.is_overdue_undelivered, f.missing_event_indicator, f.late_event_count, f.shipment_revised_after_cutoff, f.source_batch_ids,
         CASE WHEN f.shipment_revised_after_cutoff THEN 'SHIPMENT_REVISED_AFTER_CUTOFF'
              WHEN f.missing_event_indicator THEN 'MISSING_EVENTS'
              WHEN f.late_event_count > 0 THEN 'LATE_EVENTS_INCLUDED' ELSE 'OK' END AS quality_status,
         sha2(concat_ws('|', f.shipment_id, f.event_count, f.latest_event_type, f.latest_event_ts, f.delivered_at, f.delay_hours,
              f.is_late_delivery, f.is_overdue_undelivered, f.missing_event_indicator, f.late_event_count,
              array_join(f.source_batch_ids, ',')), 256) AS feature_hash
  FROM f) s
ON t.snapshot_id = s.snapshot_id AND t.shipment_id = s.shipment_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *"""

PERF_SQL = """
MERGE INTO raja_b.gold.delivery_performance t USING (
  SELECT snapshot_id, first(as_of_timestamp) AS as_of_timestamp, first(knowledge_cutoff) AS knowledge_cutoff, current_timestamp() AS feature_generated_at,
         carrier_id, service_level, count(*) AS shipments, sum(CASE WHEN is_delivered THEN 1 ELSE 0 END) AS delivered,
         sum(CASE WHEN is_late_delivery THEN 1 ELSE 0 END) AS late_deliveries,
         round(1 - sum(CASE WHEN is_late_delivery THEN 1 ELSE 0 END) / nullif(sum(CASE WHEN is_delivered THEN 1 ELSE 0 END),0), 4) AS on_time_rate,
         round(avg(delay_hours), 2) AS avg_delay_hours, max(delay_hours) AS max_delay_hours,
         sum(CASE WHEN is_overdue_undelivered THEN 1 ELSE 0 END) AS overdue_undelivered
  FROM raja_b.gold.shipment_features WHERE snapshot_id = :snap GROUP BY snapshot_id, carrier_id, service_level) s
ON t.snapshot_id = s.snapshot_id AND t.carrier_id = s.carrier_id AND t.service_level = s.service_level
WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"""

def build_gold(as_of, knowledge_cutoff=None, snapshot_id=None):
    kc = knowledge_cutoff or as_of
    snap = snapshot_id or f"asof={as_of}|kc={kc}"
    p = {"as_of": as_of, "kc": kc, "snap": snap}
    execute(FEATURES_SQL, p); execute(PERF_SQL, p)
    return snap
