"""Offline reference: deterministic click reconciliation, not a Flink job."""
import argparse
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

def event_time(value):
    t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("Timestamp must include an offset")
    return t.astimezone(timezone.utc)

def reconcile(events, window_seconds=60):
    if not isinstance(window_seconds, int) or window_seconds <= 0:
        raise ValueError("Positive integer window required")
    unique = {}
    for e in events:
        if e["event_type"] != "click":
            raise ValueError("Only click events supported")
        if type(e["charge_micros"]) is not int or e["charge_micros"] < 0:
            raise ValueError("Charge must be nonnegative integer micros")
        if e["fraud_decision"] not in {"allow", "reject", "review"}:
            raise ValueError("Unknown fraud decision")
        for k in ("event_id", "user_id", "ad_id", "campaign_id", "advertiser_id", "currency"):
            if not isinstance(e[k], str) or not e[k]:
                raise ValueError(f"Missing identifier: {k}")
        event_time(e["event_time"])
        key = e["event_id"]
        if key in unique and unique[key] != e:
            raise ValueError(f"Conflicting event ID: {key}")
        unique[key] = e
    rows = sorted(unique.values(), key=lambda e: (event_time(e["event_time"]), e["event_id"]))
    last = {}
    decisions = []
    totals = defaultdict(lambda: {"clicks": 0, "spend_micros": 0})
    for e in rows:
        t = event_time(e["event_time"])
        pair = (e["user_id"], e["ad_id"])
        if e["fraud_decision"] != "allow":
            status = e["fraud_decision"]
        elif pair in last and (t - last[pair]).total_seconds() < window_seconds:
            status = "duplicate_pair"
        else:
            status = "billable"
            last[pair] = t
            for level, key in (("ad", "ad_id"), ("campaign", "campaign_id"), ("advertiser", "advertiser_id")):
                bucket = (t.date().isoformat(), level, e[key], e["currency"])
                totals[bucket]["clicks"] += 1
                totals[bucket]["spend_micros"] += e["charge_micros"]
        decisions.append({"event_id": e["event_id"], "status": status})
    return {
        "input_rows": len(events), "unique_events": len(unique),
        "retry_duplicates": len(events)-len(unique), "decisions": decisions,
        "aggregates": [dict(day=k[0], level=k[1], entity_id=k[2], currency=k[3], **v)
                       for k,v in sorted(totals.items())],
    }

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("--window-seconds", type=int, default=60)
    args = parser.parse_args()
    events = [json.loads(line) for line in args.input.read_text().splitlines() if line.strip()]
    print(json.dumps(reconcile(events, args.window_seconds), indent=2))

if __name__ == "__main__":
    main()
