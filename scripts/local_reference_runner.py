import csv
import json
import logging
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data/raw/events/events.csv"
LAKE = ROOT / "data/lake"
STATE = ROOT / "state/events_checkpoint.json"
REPORTS = ROOT / "reports"
LOGS = ROOT / "logs"

LOGS.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(LOGS / "local_reference_run.log"),
    ],
)
logger = logging.getLogger("local_reference_runner")

def parse_ts(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))

def load_checkpoint():
    if not STATE.exists():
        return None
    return json.loads(STATE.read_text()).get("last_event_ts")

def write_partitioned_json(rows, layer, table):
    for row in rows:
        ts = parse_ts(row["event_ts"])
        partition = (
            LAKE / layer / table /
            f"event_year={ts.year}" /
            f"event_month={ts.month:02d}" /
            f"event_date={ts.date().isoformat()}"
        )
        partition.mkdir(parents=True, exist_ok=True)
        path = partition / "part-00000.jsonl"
        with path.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row) + "\n")

def validate(rows):
    ids = [r["event_id"] for r in rows]
    checks = [
        {"name": "row_count_positive", "passed": len(rows) > 0, "value": len(rows)},
        {"name": "event_id_unique", "passed": len(ids) == len(set(ids)), "value": len(ids)-len(set(ids))},
        {"name": "required_keys_not_null", "passed": all(r["event_id"] and r["user_id"] for r in rows), "value": 0},
        {"name": "amount_non_negative", "passed": all(float(r["amount"]) >= 0 for r in rows), "value": 0},
        {"name": "event_type_allowed", "passed": all(r["event_type"] in {"purchase","view","signup"} for r in rows), "value": 0},
    ]
    return {"passed": all(c["passed"] for c in checks), "row_count": len(rows), "checks": checks}

def main():
    started = datetime.now(timezone.utc)
    checkpoint = load_checkpoint()
    with RAW.open(newline="", encoding="utf-8") as f:
        raw = list(csv.DictReader(f))

    selected = [r for r in raw if checkpoint is None or parse_ts(r["event_ts"]) > parse_ts(checkpoint)]
    logger.info("Selected %s incremental records", len(selected))

    if not selected:
        report = {"status":"success", "message":"No new records", "input_rows":0, "checkpoint":checkpoint}
        REPORTS.mkdir(parents=True, exist_ok=True)
        (REPORTS/"local_reference_run.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2))
        return

    bronze = []
    for r in selected:
        item = dict(r)
        item["amount"] = round(float(item["amount"]), 2)
        item["ingested_at"] = datetime.now(timezone.utc).isoformat()
        bronze.append(item)
    write_partitioned_json(bronze, "bronze", "events_reference")

    seen = set()
    silver = []
    for r in bronze:
        if r["event_id"] in seen or not r["event_id"] or not r["user_id"] or r["amount"] < 0:
            continue
        seen.add(r["event_id"])
        item = dict(r)
        item["processed_at"] = datetime.now(timezone.utc).isoformat()
        silver.append(item)
    write_partitioned_json(silver, "silver", "events_reference")

    validation = validate(silver)
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS/"local_reference_validation.json").write_text(json.dumps(validation, indent=2))
    if not validation["passed"]:
        raise RuntimeError(validation)

    grouped = defaultdict(lambda: {"event_count":0, "users":set(), "total_amount":0.0})
    for r in silver:
        date = parse_ts(r["event_ts"]).date().isoformat()
        key = (date, r["country"], r["event_type"])
        grouped[key]["event_count"] += 1
        grouped[key]["users"].add(r["user_id"])
        grouped[key]["total_amount"] += r["amount"]

    gold = []
    for (date, country, event_type), m in sorted(grouped.items()):
        gold.append({
            "event_date": date,
            "country": country,
            "event_type": event_type,
            "event_count": m["event_count"],
            "unique_users": len(m["users"]),
            "total_amount": round(m["total_amount"], 2),
            "avg_amount": round(m["total_amount"] / m["event_count"], 2),
        })
    for row in gold:
        partition = LAKE/"gold"/"daily_event_metrics_reference"/f"event_date={row['event_date']}"
        partition.mkdir(parents=True, exist_ok=True)
        with (partition/"part-00000.jsonl").open("a", encoding="utf-8") as f:
            f.write(json.dumps(row)+"\n")

    latest = max(parse_ts(r["event_ts"]) for r in selected).isoformat()
    STATE.parent.mkdir(parents=True, exist_ok=True)
    STATE.write_text(json.dumps({"last_event_ts": latest}, indent=2))

    ended = datetime.now(timezone.utc)
    report = {
        "status":"success",
        "runner":"dependency-light reference runner",
        "production_engine":"PySpark",
        "architecture":["bronze","silver","gold"],
        "input_rows":len(selected),
        "silver_rows":len(silver),
        "gold_rows":len(gold),
        "partitions_written":len({parse_ts(r["event_ts"]).date().isoformat() for r in selected}),
        "checkpoint_before":checkpoint,
        "checkpoint_after":latest,
        "validation":validation,
        "duration_seconds":round((ended-started).total_seconds(), 6),
    }
    (REPORTS/"local_reference_run.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))

if __name__ == "__main__":
    main()
