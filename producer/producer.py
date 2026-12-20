"""Replays the REES46 sample into Kafka as if the events were happening now.

    python producer/producer.py --file data/sample.csv --rate 300

* Each CSV row becomes one JSON message on topic `shop-events`; event_time is replaced by the
  current time (the original time is kept in `orig_time`).
* Message key = product_id  -> all events of one product go to the same partition (see README).
* The rate and pause flag are read from MongoDB (control._id="producer") every second, so the
  dashboard can change the speed while the system runs.
* A "flash sale" (control._id="flash_sale", written by the dashboard) injects extra view/cart/
  purchase events for one product until its end time.
"""
import argparse
import csv
import json
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from pymongo import MongoClient

ap = argparse.ArgumentParser()
ap.add_argument("--file", default="data/sample.csv")
ap.add_argument("--bootstrap", default="localhost:9092")
ap.add_argument("--topic", default="shop-events")
ap.add_argument("--mongo", default="mongodb://localhost:27017")
ap.add_argument("--db", default="shopflow")
ap.add_argument("--rate", type=float, default=None, help="initial events/s (overrides the stored value)")
ap.add_argument("--no-loop", action="store_true", help="stop at the end of the file instead of starting again")
args = ap.parse_args()

db = MongoClient(args.mongo)[args.db]
control = db.control
if args.rate is not None:
    control.update_one({"_id": "producer"}, {"$set": {"rate": args.rate, "paused": False}}, upsert=True)

producer = Producer({
    "bootstrap.servers": args.bootstrap,
    "linger.ms": 20,          # small batches -> high throughput, still low latency
    "acks": "1",
    "compression.type": "lz4",
})

delivery_errors = 0


def on_delivery(err, _msg):
    global delivery_errors
    if err is not None:
        delivery_errors += 1


def send(event: dict):
    payload = json.dumps(event, separators=(",", ":")).encode()
    key = str(event["product_id"]).encode()
    while True:
        try:
            producer.produce(args.topic, value=payload, key=key, on_delivery=on_delivery)
            return
        except BufferError:          # local queue full -> let it drain
            producer.poll(0.05)


def rows_forever():
    """Yields CSV rows as dicts; starts again at the end of the file (unless --no-loop)."""
    while True:
        with open(args.file, "r", encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                yield r
        if args.no_loop:
            return
        print("[producer] end of file, starting again")


def to_event(r: dict, now_ms: int) -> dict:
    return {
        "event_time": now_ms,
        "event_type": r["event_type"],
        "product_id": int(r["product_id"]),
        "category_id": int(r["category_id"]) if r["category_id"] else None,
        "category_code": r["category_code"] or None,
        "brand": r["brand"] or None,
        "price": float(r["price"]) if r["price"] else 0.0,
        "user_id": int(r["user_id"]),
        "user_session": r["user_session"],
        "orig_time": r["event_time"],
        "synthetic": False,
    }


def flash_events(fs: dict, n_views: int, now_ms: int):
    """Synthetic shoppers for the flash-sale product."""
    p = fs["product"]
    for _ in range(n_views):
        uid = random.randint(600_000_000, 600_200_000)
        base = {
            "event_time": now_ms, "product_id": p["product_id"], "category_id": p.get("category_id"),
            "category_code": p.get("category_code"), "brand": p.get("brand"), "price": p.get("price", 0.0),
            "user_id": uid, "user_session": str(uuid.uuid4()), "orig_time": None, "synthetic": True,
        }
        yield {**base, "event_type": "view"}
        if random.random() < fs.get("cart_ratio", 0.15):
            yield {**base, "event_type": "cart"}
            if random.random() < fs.get("purchase_ratio", 0.4):
                yield {**base, "event_type": "purchase"}


def main():
    rows = rows_forever()
    rate, paused, flash = 300.0, False, None
    tick = 0.05                      # send in 50 ms slices
    carry = flash_carry = 0.0
    sent_total = sent_window = 0
    last_ctrl = last_report = last_t = time.time()

    print(f"[producer] -> {args.bootstrap} topic={args.topic}  (Ctrl+C to stop)")
    try:
        while True:
            t = time.time()
            # --- read the control documents once per second
            if t - last_ctrl >= 1.0 or sent_total == 0:
                c = control.find_one({"_id": "producer"}) or {}
                rate, paused = float(c.get("rate", rate)), bool(c.get("paused", False))
                fs = control.find_one({"_id": "flash_sale"})
                now_utc = datetime.now(timezone.utc).replace(tzinfo=None)
                flash = fs if fs and fs.get("active") and fs.get("until") and fs["until"] > now_utc else None
                last_ctrl = t

            now_ms = int(t * 1000)
            dt, last_t = t - last_t, t          # real elapsed time, so the rate stays right if a slice runs late
            if not paused:
                carry += rate * dt
                n = int(carry)
                carry -= n
                for _ in range(n):
                    r = next(rows, None)
                    if r is None:
                        print("[producer] file finished")
                        return
                    send(to_event(r, now_ms))
                sent_total += n
                sent_window += n
            if flash:
                flash_carry += flash.get("views_per_sec", 40) * dt
                k = int(flash_carry)
                flash_carry -= k
                for e in flash_events(flash, k, now_ms):
                    send(e)
                    sent_total += 1
                    sent_window += 1
            producer.poll(0)

            # --- status for the dashboard, every 2 s
            if t - last_report >= 2.0:
                actual = sent_window / (t - last_report)
                control.update_one({"_id": "producer_status"}, {"$set": {
                    "actual_rate": round(actual, 1), "target_rate": rate, "paused": paused,
                    "sent_total": sent_total, "flash_active": bool(flash),
                    "delivery_errors": delivery_errors,
                    "updated_at": datetime.now(timezone.utc).replace(tzinfo=None),
                }}, upsert=True)
                print(f"[producer] {actual:7.0f} ev/s  (target {rate:.0f})  total={sent_total:,}"
                      f"{'  FLASH SALE' if flash else ''}{'  PAUSED' if paused else ''}")
                sent_window, last_report = 0, t

            sleep = tick - (time.time() - t)
            if sleep > 0:
                time.sleep(sleep)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        print(f"[producer] stopped after {sent_total:,} events")


if __name__ == "__main__":
    main()
