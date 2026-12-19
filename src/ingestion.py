"""Bronze ingestion: land files in a UC volume, then append raw rows (all STRING) + lineage metadata."""
import json, re
from pathlib import Path
from sql_client import CONFIG, client, execute, scalar

IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

def upload_batch(batch, local_dir: Path):
    w = client(); out = {}
    for fn in ("shipments.csv", "delivery_events.json"):
        remote = f"{CONFIG['landing_volume']}/{batch}/{fn}"
        with open(Path(local_dir) / batch / fn, "rb") as f:
            w.files.upload(remote, f, overwrite=True)
        out[fn] = remote
    return out

def count_source_rows(path: Path, csv_header: bool):
    n = sum(1 for l in Path(path).read_text(encoding="utf-8").splitlines() if l.strip())
    return n - (1 if csv_header else 0)

def ingest_shipments(path, batch_id, run_id, available_at):
    """CSV is read positionally as strings; the header row is used to map names so column drift is detectable."""
    src = f"read_files('{path}', format=>'csv', header=>'false', inferColumnTypes=>'false')"
    hdr = execute(f"SELECT * FROM {src} WHERE _c0 = 'shipment_id' LIMIT 1")
    if not hdr:
        raise ValueError("HEADER_NOT_FOUND: first column of the CSV header must be shipment_id")
    names = [v for k, v in sorted(((k, v) for k, v in hdr[0].items() if re.fullmatch(r"_c\d+", k)), key=lambda kv: int(kv[0][2:])) if v is not None]
    idx = {n: i for i, n in enumerate(names)}
    expected = CONFIG["shipments"]["expected_columns"]
    def col(n): return f"_c{idx[n]}" if n in idx else "CAST(NULL AS STRING)"
    extras = [n for n in names if n not in expected]
    safe_extras = [n for n in extras if IDENT.match(n)]
    all_pairs = ", ".join(f"'{n}', _c{i}" for n, i in idx.items() if IDENT.match(n))
    extra_json = "to_json(named_struct(" + ", ".join(f"'{n}', _c{idx[n]}" for n in safe_extras) + "), map('ignoreNullFields','false'))" if safe_extras else "CAST(NULL AS STRING)"
    if len(extras) != len(safe_extras):
        extra_json = "to_json(named_struct('<unsafe_column_name>', 'present'))"
    raw = f"to_json(named_struct({all_pairs}), map('ignoreNullFields','false'))"
    sql = f"""
    INSERT INTO raja_b.bronze.shipments_raw
    WITH s AS (SELECT *, _metadata.file_path AS source_file FROM {src}),
         r AS (SELECT s.*, {raw} AS raw_record FROM s WHERE _c0 IS NULL OR _c0 <> 'shipment_id')
    SELECT sha2(concat_ws('|', :batch_id, source_file, raw_record, CAST(row_number() OVER (PARTITION BY raw_record ORDER BY raw_record) AS STRING)), 256),
           :batch_id, :attempt_id, source_file, current_timestamp(), CAST(:available_at AS TIMESTAMP), :schema_version,
           :source_columns, {extra_json},
           {col('shipment_id')}, {col('origin')}, {col('destination')}, {col('shipment_created_at')},
           {col('promised_delivery_at')}, {col('carrier_id')}, {col('service_level')}, {col('declared_weight_kg')}, raw_record
    FROM r"""
    res = execute(sql, {"batch_id": batch_id, "attempt_id": run_id, "available_at": available_at,
                        "schema_version": CONFIG["schema_version"], "source_columns": ",".join(names)})
    return int(scalar("SELECT count(*) FROM raja_b.bronze.shipments_raw WHERE batch_id=:b AND attempt_id=:a", {"b": batch_id, "a": run_id}))

def ingest_events(path, batch_id, run_id, available_at):
    """JSON lines are read as raw text; keys parsed into map<string,string> so malformed lines and extra keys stay visible."""
    exp = CONFIG["events"]["expected_columns"]
    exp_arr = "array(" + ",".join(f"'{c}'" for c in exp) + ")"
    sql = f"""
    INSERT INTO raja_b.bronze.delivery_events_raw
    WITH s AS (SELECT value AS raw_payload, _metadata.file_path AS source_file FROM read_files('{path}', format=>'text')),
         p AS (SELECT s.*, from_json(raw_payload, 'map<string,string>') AS m FROM s WHERE trim(raw_payload) <> '')
    SELECT sha2(concat_ws('|', :batch_id, source_file, raw_payload, CAST(row_number() OVER (PARTITION BY raw_payload ORDER BY raw_payload) AS STRING)), 256),
           :batch_id, :attempt_id, source_file, current_timestamp(), CAST(:available_at AS TIMESTAMP), :schema_version,
           m IS NOT NULL,
           array_join(array_sort(map_keys(m)), ','),
           CASE WHEN m IS NOT NULL AND size(map_keys(map_filter(m, (k, v) -> NOT array_contains({exp_arr}, k)))) > 0
                THEN to_json(map_filter(m, (k, v) -> NOT array_contains({exp_arr}, k))) END,
           m['event_id'], m['shipment_id'], m['event_type'], m['event_timestamp'], m['event_location'], m['source_system'], raw_payload
    FROM p"""
    execute(sql, {"batch_id": batch_id, "attempt_id": run_id, "available_at": available_at, "schema_version": CONFIG["schema_version"]})
    return int(scalar("SELECT count(*) FROM raja_b.bronze.delivery_events_raw WHERE batch_id=:b AND attempt_id=:a", {"b": batch_id, "a": run_id}))
