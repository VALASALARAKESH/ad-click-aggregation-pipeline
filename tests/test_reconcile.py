import json
import unittest
from pathlib import Path
from src.reconcile import reconcile

class ReconciliationTests(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[1] / "examples/clicks.jsonl"
        self.events = [json.loads(x) for x in path.read_text().splitlines()]

    def test_totals(self):
        result = reconcile(self.events)
        self.assertEqual(result["retry_duplicates"], 1)
        row = next(x for x in result["aggregates"] if x["level"] == "advertiser")
        self.assertEqual((row["clicks"], row["spend_micros"]), (3, 800000))

    def test_replay_order(self):
        self.assertEqual(reconcile(self.events), reconcile(list(reversed(self.events))))

    def test_boundary(self):
        d = {x["event_id"]: x["status"] for x in reconcile(self.events)["decisions"]}
        self.assertEqual(d["c2"], "duplicate_pair")
        self.assertEqual(d["c3"], "billable")

    def test_fraud_and_review(self):
        d = {x["event_id"]: x["status"] for x in reconcile(self.events)["decisions"]}
        self.assertEqual(d["c4"], "reject")
        self.assertEqual(d["c5"], "review")

    def test_conflicting_id(self):
        with self.assertRaises(ValueError):
            reconcile(self.events + [dict(self.events[0], charge_micros=999)])

    def test_invalid_charge(self):
        with self.assertRaises(ValueError):
            reconcile([dict(self.events[0], charge_micros=0.25)])

    def test_currency_isolation(self):
        rows = reconcile([self.events[0], dict(self.events[-1], currency="EUR")])["aggregates"]
        self.assertEqual({x["currency"] for x in rows}, {"USD", "EUR"})

if __name__ == "__main__":
    unittest.main()
