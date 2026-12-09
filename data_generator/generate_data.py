"""Generate immutable daily batches of fictional baggage scans."""
import argparse
import csv
import json
import random
from datetime import date, datetime, time, timedelta
from pathlib import Path

AIRPORTS = dict(AMD="Ahmedabad", BOM="Mumbai", DEL="Delhi", BLR="Bengaluru",
                HYD="Hyderabad", MAA="Chennai", CCU="Kolkata", GOI="Goa",
                PNQ="Pune", COK="Kochi")
EVENTS = ("CHECKED_IN", "SECURITY_SCREENED", "SORTED", "LOADED", "DELIVERED")


def generate(output, days=20, flights=50, bags=200, start="2026-11-01",
             seed=42, defect_rate=0.03):
    if min(days, flights, bags) < 1 or not 0 <= defect_rate <= 1:
        raise ValueError("Positive counts and defect rate between 0 and 1 required")
    root = Path(output)
    if root.exists() and any(root.iterdir()):
        raise FileExistsError("Choose a fresh output directory; never replace a landed batch")
    root.mkdir(parents=True, exist_ok=True)
    (root / "airports").mkdir()
    with (root / "airports/airports.csv").open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["airport_code", "airport_name", "city"])
        w.writerows((code, city + " Airport", city) for code, city in AIRPORTS.items())
    rng = random.Random(seed)
    bag_no = event_no = 0
    for d in range(days):
        day = date.fromisoformat(start) + timedelta(days=d)
        paths = {}
        for kind, filename in (("flights", "flights.csv"), ("baggage", "baggage.csv"),
                                ("scan_events", "events.json")):
            folder = root / kind / f"ingest_date={day}"
            folder.mkdir(parents=True)
            paths[kind] = folder / filename
        with paths["flights"].open("w", newline="") as ff, paths["baggage"].open("w", newline="") as bf, paths["scan_events"].open("w") as ef:
            fw, bw = csv.writer(ff), csv.writer(bf)
            fw.writerow(["flight_id","airline","origin_airport","destination_airport","departure_time","arrival_time","service_date"])
            bw.writerow(["bag_id","flight_id","weight_kg","service_date"])
            for i in range(flights):
                fid = f"FL-{day}-{i:04d}"
                origin, dest = rng.sample(list(AIRPORTS), 2)
                airline = f"Airline_{rng.choice('ABCDE')}"
                dep = datetime.combine(day, time(rng.randint(8, 16), rng.randrange(60)))
                arr = dep + timedelta(minutes=rng.randint(60, 180))
                fw.writerow([fid, airline, origin, dest, dep, arr, day])
                for _ in range(bags):
                    bag_no += 1
                    bid = f"BAG{bag_no:09d}"
                    bw.writerow([bid, fid, round(rng.uniform(5, 30), 2), day])
                    check = dep - timedelta(minutes=rng.randint(120, 180))
                    screen = check + timedelta(minutes=rng.randint(10, 35))
                    sort = screen + timedelta(minutes=rng.randint(10, 35) + (15 if origin == "DEL" else 0))
                    load = dep - timedelta(minutes=rng.randint(10, 20))
                    delay = rng.random() < (0.13 if dest == "BOM" else 0.07)
                    deliver = arr + timedelta(minutes=rng.randint(31, 90) if delay else rng.randint(5, 30))
                    previous = None
                    for event, ts in zip(EVENTS, (check, screen, sort, load, deliver)):
                        event_no += 1
                        row = dict(event_id=f"EVT{event_no:010d}", bag_id=bid,
                                   airport_code=dest if event == "DELIVERED" else origin,
                                   event_type=event, event_timestamp=ts.isoformat(sep=" "))
                        if rng.random() < defect_rate:
                            defect = rng.choice(["duplicate", "null", "type", "timestamp", "airport"])
                            if defect == "duplicate" and previous:
                                row = previous.copy()
                            elif defect == "null":
                                row["bag_id"] = None
                            elif defect == "timestamp":
                                row["event_timestamp"] = "INVALID"
                            elif defect == "airport":
                                row["airport_code"] = "ZZZ"
                            else:
                                row["event_type"] = "UNKNOWN"
                        ef.write(json.dumps(row) + "\n")
                        previous = row.copy()
        print(f"Generated {day}")
    return {"airports": len(AIRPORTS), "flights": days*flights, "baggage": bag_no, "scan_events": event_no}


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", default="generated_data")
    p.add_argument("--days", type=int, default=20)
    p.add_argument("--flights", type=int, default=50)
    p.add_argument("--bags", type=int, default=200)
    p.add_argument("--start", default="2026-11-01")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--defect-rate", type=float, default=0.03)
    print(generate(**vars(p.parse_args())))
