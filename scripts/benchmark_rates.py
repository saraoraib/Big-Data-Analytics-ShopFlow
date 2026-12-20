"""Throughput and end-to-end latency at several input rates (paper: Performance highlights).

Needs the whole system running (producer, StreamingJob). For each rate it sets the producer
speed through MongoDB, waits for the pipeline to settle, then reads the per-batch metrics.

    python scripts/benchmark_rates.py --rates 300 1000 3000 --warmup 40 --measure 90
"""
import argparse
import csv
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--mongo", default="mongodb://localhost:27017")
ap.add_argument("--rates", type=int, nargs="+", default=[300, 1000, 3000])
ap.add_argument("--warmup", type=int, default=40, help="seconds to wait after changing the rate")
ap.add_argument("--measure", type=int, default=90, help="seconds to measure")
ap.add_argument("--out", default="results/throughput_latency.csv")
a = ap.parse_args()

db = MongoClient(a.mongo).shopflow


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


rows = []
for rate in a.rates:
    print(f"rate {rate} ev/s: warming up {a.warmup}s ...")
    db.control.update_one({"_id": "producer"}, {"$set": {"rate": rate, "paused": False}}, upsert=True)
    time.sleep(a.warmup)
    t0 = utcnow()
    time.sleep(a.measure)
    t1 = utcnow()
    m = list(db.stream_metrics.find({"written_at": {"$gte": t0, "$lt": t1}}))
    st = db.control.find_one({"_id": "producer_status"}) or {}
    if not m:
        print("  no metrics - is StreamingJob running?")
        continue
    lat = np.array([x["latency_avg_ms"] for x in m]) / 1000
    lat_max = np.array([x["latency_max_ms"] for x in m]) / 1000
    thr = sum(x["rows"] for x in m) / (t1 - t0).total_seconds()
    row = {"target_rate": rate, "producer_rate": st.get("actual_rate"), "processed_per_s": round(thr, 1),
           "batches": len(m), "latency_avg_median_s": round(float(np.median(lat)), 2),
           "latency_avg_p95_s": round(float(np.percentile(lat, 95)), 2),
           "latency_max_p95_s": round(float(np.percentile(lat_max, 95)), 2)}
    print("  ", row)
    rows.append(row)

Path(a.out).parent.mkdir(parents=True, exist_ok=True)
with open(a.out, "w", newline="") as f:
    w = csv.DictWriter(f, fieldnames=list(rows[0]))
    w.writeheader()
    w.writerows(rows)
print("wrote", a.out)
