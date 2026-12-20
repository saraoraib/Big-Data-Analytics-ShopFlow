# Takes the first N rows of 2019-Oct.csv (the file is sorted by time).
# Run: python data/make_sample.py --input "path/to/2019-Oct.csv" --rows 2000000 --out data/sample.csv
# Don't save the CSV in Excel, it breaks the long ids.
import argparse
import time

ap = argparse.ArgumentParser()
ap.add_argument("--input", required=True)
ap.add_argument("--rows", type=int, default=2_000_000)
ap.add_argument("--out", default="data/sample.csv")
a = ap.parse_args()

t0 = time.time()
with open(a.input, "r", encoding="utf-8", newline="") as src, open(a.out, "w", encoding="utf-8", newline="") as dst:
    header = src.readline()
    expected = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
    if header.strip() != expected:
        raise SystemExit(f"Unexpected header:\n  {header.strip()}\nexpected:\n  {expected}")
    dst.write(header)
    n = 0
    for line in src:
        dst.write(line)
        n += 1
        if n >= a.rows:
            break
        if n % 500_000 == 0:
            print(f"  {n:,} rows ...")
print(f"Wrote {n:,} rows to {a.out} in {time.time() - t0:.1f} s")
