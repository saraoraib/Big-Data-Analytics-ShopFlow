"""Cut a sample out of the REES46 file (2019-Oct.csv, ~42M rows, ~5 GB).

    python data/make_sample.py --input "C:/Users/you/Downloads/2019-Oct.csv" --rows 2000000 --out data/sample.csv
    python data/make_sample.py --input "C:/Users/you/Downloads/2019-Oct.csv" --rows 50000   --out data/sample_small.csv

Takes the first N rows (the file is sorted by time, so the sample keeps real sessions and the
real daily rhythm). Streams line by line, so it needs almost no memory.
IMPORTANT: never open and re-save the CSV in Excel - it turns the 19-digit category_id into 2.05E+18.
"""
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
