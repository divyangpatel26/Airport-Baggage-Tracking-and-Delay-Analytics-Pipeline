import csv
import json
import tempfile
import unittest
from pathlib import Path
from data_generator.generate_data import generate, EVENTS

class GeneratorTests(unittest.TestCase):
    def test_counts_and_relationships(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)/"data"
            counts = generate(root, days=2, flights=3, bags=4, defect_rate=0)
            self.assertEqual(counts, dict(airports=10, flights=6,baggage=24,scan_events=120))
            flight_rows, bag_rows, scans = [], [], []
            for p in root.glob("flights/*/*.csv"):
                with p.open() as f: flight_rows.extend(csv.DictReader(f))
            for p in root.glob("baggage/*/*.csv"):
                with p.open() as f: bag_rows.extend(csv.DictReader(f))
            for p in root.glob("scan_events/*/*.json"):
                scans.extend(json.loads(line) for line in p.read_text().splitlines())
            self.assertEqual(len(scans),120)
            self.assertEqual(len({x["event_id"] for x in scans}),120)
            flights = {r["flight_id"]:r for r in flight_rows}
            bags = {r["bag_id"]:r for r in bag_rows}
            for bag in bags.values(): self.assertIn(bag["flight_id"], flights)
            for scan in scans:
                flight = flights[bags[scan["bag_id"]]["flight_id"]]
                self.assertEqual(scan["airport_code"],flight["destination_airport" if scan["event_type"]=="DELIVERED" else "origin_airport"])
            for bid in bags:
                events = [x for x in scans if x["bag_id"]==bid]
                self.assertEqual([x["event_type"] for x in events],list(EVENTS))
                self.assertEqual([x["event_timestamp"] for x in events], sorted(x["event_timestamp"] for x in events))

    def test_reproducibility_and_defects(self):
        with tempfile.TemporaryDirectory() as tmp:
            a,b = Path(tmp)/"a",Path(tmp)/"b"
            for root in (a,b): generate(root,1,3,30,defect_rate=0.5)
            files = sorted(p.relative_to(a) for p in a.rglob("*") if p.is_file())
            for p in files: self.assertEqual((a/p).read_bytes(),(b/p).read_bytes())
            rows = [json.loads(line) for p in a.glob("scan_events/*/*.json") for line in p.read_text().splitlines()]
            self.assertEqual(len(rows),450)
            self.assertTrue(any(r["bag_id"] is None for r in rows))
            self.assertTrue(any(r["event_timestamp"]=="INVALID" for r in rows))
            self.assertLess(len(set(r["event_id"] for r in rows)),len(rows))
            with self.assertRaises(FileExistsError): generate(a)

    def test_invalid_parameters(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ValueError): generate(tmp,days=0)
            with self.assertRaises(ValueError): generate(tmp,defect_rate=2)

if __name__ == "__main__":
    unittest.main()
