"""Deterministic synthetic logistics data generator (seed fixed). No real data.

Batches (named test modes):
  B001 happy         clean shipments.csv + delivery_events.json (window 2026-12-01..2026-12-12)
  B002 faults+late   injected faults (dup, missing keys, bad ts/number, orphan, bad type, malformed JSON,
                     future event) + 6 late-arriving valid events + new shipments
  B003 drift_ok      approved additive columns (priority_flag in CSV, device_id in JSON)
  B004 drift_bad     unapproved column (carrier_notes) + incompatible type (epoch ints in event_timestamp)
Outputs: <out>/<BATCH>/shipments.csv, delivery_events.json, <out>/batches.json, <out>/injected_labels.json
"""
import argparse, csv, json, random
from datetime import datetime, timedelta
from pathlib import Path

FMT = "%Y-%m-%d %H:%M:%S"
BASE = datetime(2026, 12, 1)
LOCS = ["Chennai", "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Pune", "Kolkata", "Kochi"]
SERVICES = ["STANDARD", "EXPRESS", "ECONOMY"]
CARRIERS = ["C01", "C02", "C03", "C04", "C05"]
EXTREME = {"S0007": 150, "S0042": 160, "S0111": 170}   # injected extreme delay (hours)
ts = lambda d: d.strftime(FMT)

def build(seed=16):
    rnd = random.Random(seed)
    ships, events = {}, {}
    def mk_ship(n, lo_h, hi_h):
        sid = f"S{n:04d}"
        created = BASE + timedelta(hours=rnd.randint(lo_h, hi_h))
        if sid in EXTREME: created = BASE + timedelta(hours=rnd.randint(1, 20))
        planned = 48 if sid in EXTREME else rnd.choice([24, 36, 48, 60, 72, 96])
        o, d = rnd.sample(LOCS, 2)
        ships[sid] = dict(shipment_id=sid, origin=o, destination=d, shipment_created_at=created,
                          promised_delivery_at=created + timedelta(hours=planned), carrier_id=rnd.choice(CARRIERS),
                          service_level=rnd.choice(SERVICES), declared_weight_kg=round(rnd.uniform(1, 480), 1))
        delay = EXTREME.get(sid, max(-12, min(24, round(rnd.gauss(0, 6)))))
        evs = [("PICKED_UP", created + timedelta(hours=rnd.randint(1, 6)))]
        for i in range(rnd.randint(1, 3)):
            evs.append(("IN_TRANSIT", created + timedelta(hours=planned * (i + 1) / 4 + rnd.randint(0, 2))))
        if delay > 6: evs.append(("DELAYED", ships[sid]["promised_delivery_at"] - timedelta(hours=2)))
        evs.append(("DELIVERED", ships[sid]["promised_delivery_at"] + timedelta(hours=delay)))
        events[sid] = [dict(event_id=f"E{n:04d}-{k+1}", shipment_id=sid, event_type=t, event_timestamp=e,
                            event_location=rnd.choice(LOCS), source_system=rnd.choice(["PARTNER_A", "PARTNER_B", "TMS"]))
                       for k, (t, e) in enumerate(sorted(evs, key=lambda x: x[1]))]
    for n in range(1, 151): mk_ship(n, 0, 192)          # B001 shipments S0001..S0150
    for n in range(151, 171): mk_ship(n, 264, 300)      # B002 shipments (created Dec 12..13)
    for n in range(171, 181): mk_ship(n, 336, 360)      # B003 shipments (created Dec 15)
    return ships, events

def write_csv(path, rows, cols):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n"); w.writerow(cols)
        for r in rows: w.writerow([r.get(c, "") for c in cols])

def write_jsonl(path, lines):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")

def ship_row(s): return {**s, "shipment_created_at": ts(s["shipment_created_at"]), "promised_delivery_at": ts(s["promised_delivery_at"])}
def ev_json(e, **extra): return json.dumps({**e, "event_timestamp": ts(e["event_timestamp"]) if isinstance(e["event_timestamp"], datetime) else e["event_timestamp"], **extra})

def generate(out: Path):
    ships, events = build()
    SC = ["shipment_id","origin","destination","shipment_created_at","promised_delivery_at","carrier_id","service_level","declared_weight_kg"]
    B1_END, B2_END, B3_END = datetime(2026,12,12), datetime(2026,12,15), datetime(2026,12,16)
    allev = [e for s in events.values() for e in s]
    late_pick = [e for e in allev if e["event_type"] == "DELIVERED" and e["shipment_id"] <= "S0100"
                 and BASE + timedelta(days=3) < e["event_timestamp"] < BASE + timedelta(days=9)
                 and e["shipment_id"] not in EXTREME][:6]
    late_ids = {e["event_id"] for e in late_pick}
    labels = {"extreme_delay_shipments": sorted(EXTREME), "late_event_ids": sorted(late_ids), "faults": {}}

    # ---- B001 happy ----
    b1s = [ship_row(ships[f"S{n:04d}"]) for n in range(1, 151)]
    b1e = [e for e in allev if int(e["shipment_id"][1:]) <= 150 and e["event_timestamp"] < B1_END and e["event_id"] not in late_ids]
    write_csv(out/"B001"/"shipments.csv", b1s, SC)
    write_jsonl(out/"B001"/"delivery_events.json", [ev_json(e) for e in b1e])

    # ---- B002 faults + late ----
    b2s = [ship_row(ships[f"S{n:04d}"]) for n in range(151, 171)]
    f = labels["faults"]
    b2s.append({**ship_row(ships["S0151"]), "shipment_id": "S0151"})                    # exact duplicate shipment row
    f["DUPLICATE_IN_BATCH_shipment"] = ["S0151"]
    b2s.append({**ship_row(ships["S0160"]), "shipment_id": ""}); f["MISSING_SHIPMENT_ID_shipment"] = ["<blank>"]
    b2s.append({**ship_row(ships["S0161"]), "shipment_id": "S0901", "shipment_created_at": "2026-13-45 99:99:99"}); f["INVALID_CREATED_AT"] = ["S0901"]
    b2s.append({**ship_row(ships["S0162"]), "shipment_id": "S0902", "declared_weight_kg": "heavy"}); f["INVALID_WEIGHT"] = ["S0902"]
    b2s.append({**ship_row(ships["S0163"]), "shipment_id": "S0903", "declared_weight_kg": "-5"}); f["INVALID_WEIGHT"] += ["S0903"]
    b2s.append({**ship_row(ships["S0164"]), "shipment_id": "S0904", "service_level": "TELEPORT"}); f["INVALID_SERVICE_LEVEL"] = ["S0904"]
    b2e = [e for e in allev if 151 <= int(e["shipment_id"][1:]) <= 170 and e["event_timestamp"] < B2_END]
    b2e += [e for e in allev if int(e["shipment_id"][1:]) <= 150 and B1_END <= e["event_timestamp"] < B2_END]   # normal continuation
    b2e = [e for e in b2e if e["shipment_id"] not in ("S0901","S0902")]
    lines = [ev_json(e) for e in b2e]
    lines += [ev_json(e) for e in late_pick]                                            # LATE but valid
    lines.append(ev_json(b2e[0]));  f["DUPLICATE_IN_BATCH_event"] = [b2e[0]["event_id"]]
    lines.append(ev_json({**b2e[1], "event_id": ""})); lines.append(ev_json({**b2e[2], "event_id": None}))
    f["MISSING_EVENT_ID"] = ["<blank>", "<null>"]
    lines.append(ev_json({**b2e[3], "event_id": "EX-1", "shipment_id": None})); f["MISSING_SHIPMENT_ID_event"] = ["EX-1"]
    lines.append(ev_json({**b2e[4], "event_id": "EX-2", "event_timestamp": "2026-02-30 25:61:00"})); f["INVALID_EVENT_TIMESTAMP"] = ["EX-2"]
    lines.append(ev_json({**b2e[5], "event_id": "EX-3", "event_type": "TELEPORTED"})); f["INVALID_EVENT_TYPE"] = ["EX-3"]
    lines.append(ev_json({**b2e[6], "event_id": "EX-4", "shipment_id": "S9999"})); f["ORPHAN_SHIPMENT"] = ["EX-4"]
    lines.append(ev_json({**b2e[7], "event_id": "EX-5", "event_timestamp": datetime(2026,12,30,0,0,0)})); f["FUTURE_EVENT"] = ["EX-5"]
    lines.append('{"event_id": "EX-6", "shipment_id": "S0001", "event_type": "DELIVERED", "event_timestamp": '); f["PARSE_ERROR"] = ["EX-6"]
    write_csv(out/"B002"/"shipments.csv", b2s, SC)
    write_jsonl(out/"B002"/"delivery_events.json", lines)

    # ---- B003 approved additive drift ----
    b3s = [{**ship_row(ships[f"S{n:04d}"]), "priority_flag": rnd_flag(n)} for n in range(171, 181)]
    b3e = [e for e in allev if 171 <= int(e["shipment_id"][1:]) <= 180 and e["event_timestamp"] < B3_END]
    b3e += [e for e in allev if int(e["shipment_id"][1:]) <= 170 and B2_END <= e["event_timestamp"] < B3_END]
    write_csv(out/"B003"/"shipments.csv", b3s, SC + ["priority_flag"])
    write_jsonl(out/"B003"/"delivery_events.json", [ev_json(e, device_id=f"DEV{abs(hash(e['event_id'])) % 50:02d}" if False else f"DEV{int(e['event_id'][1:5]) % 50:02d}") for e in b3e])

    # ---- B004 incompatible: unapproved column + epoch-integer timestamps ----
    b4s = [{**ship_row({**ships["S0001"], "shipment_id": f"S{n:04d}"}), "carrier_notes": "n/a"} for n in range(181, 186)]
    b4e = []
    for k in range(20):
        e = {**b3e[k], "event_id": f"E9{k:03d}", "shipment_id": "S0001"}
        b4e.append(json.dumps({**e, "event_timestamp": int(datetime(2026,12,16,k).timestamp())}))
    write_csv(out/"B004"/"shipments.csv", b4s, SC + ["carrier_notes"])
    write_jsonl(out/"B004"/"delivery_events.json", b4e)

    manifest = {
      "B001": {"available_at": "2026-12-12 00:00:00", "window_start": "2026-12-01 00:00:00", "mode": "happy"},
      "B002": {"available_at": "2026-12-15 00:00:00", "window_start": "2026-12-12 00:00:00", "mode": "faults_and_late"},
      "B003": {"available_at": "2026-12-16 00:00:00", "window_start": "2026-12-15 00:00:00", "mode": "additive_drift_approved"},
      "B004": {"available_at": "2026-12-17 00:00:00", "window_start": "2026-12-16 00:00:00", "mode": "incompatible_drift"}}
    for b in manifest:
        for fn in ("shipments.csv", "delivery_events.json"):
            p = out/b/fn; n = sum(1 for l in p.read_text(encoding="utf-8").splitlines() if l.strip()) - (1 if fn.endswith("csv") else 0)
            manifest[b]["shipment_rows" if fn.endswith("csv") else "event_rows"] = manifest[b].get("shipment_rows", 0) + n if fn.endswith("csv") else n
    (out/"batches.json").write_text(json.dumps(manifest, indent=2))
    (out/"injected_labels.json").write_text(json.dumps(labels, indent=2))
    return manifest, labels

def rnd_flag(n): return "HIGH" if n % 3 == 0 else "NORMAL"

if __name__ == "__main__":
    ap = argparse.ArgumentParser(); ap.add_argument("--out", default="data/generated")
    a = ap.parse_args(); m, l = generate(Path(a.out)); print(json.dumps(m, indent=1)); print(json.dumps(l)[:400])
