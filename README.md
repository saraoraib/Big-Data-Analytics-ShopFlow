# ShopFlow — Real-Time Customer Behavior Insights for Online Stores

Big Data Analytics (489124) course project · Sara Oraib Hamarsheh (12557763) · An-Najah National University

A store owner's dashboard that shows, within seconds: products that are viewed a lot but rarely added
to the cart, the estimated cart value that is not converted to sales, products that suddenly become popular, and where in
the funnel (view → cart → purchase) shoppers leave, per category and brand.

```
 REES46 CSV ──► producer.py ──► Kafka topic "shop-events" ──► Spark Structured Streaming (Scala)
 (replayed at a     (JSON, key =     (3 partitions)            Q1 product windows 5 min / 1 min, watermark 2 min
  controllable      product_id,                                    + HyperLogLog distinct shoppers
  rate)             event time = now)                          Q2 Count-Min Sketch heavy hitters per window
        ▲                                                      Q3 per-batch throughput / latency
        │ rate, flash sale                                                │ foreachBatch upsert
        │                                                                 ▼
 Streamlit dashboard  ◄──────────────── MongoDB "shopflow" ◄──── Spark SQL (InsightsJob, every 60 s)  
 (controls + insights)                  product_windows, heavy_hitters,     joins windows with the product
                                        products, insight_*, funnel_*       catalogue -> insights, funnels
```

## Repository layout

| Path | What it is |
|---|---|
| `docker-compose.yml` | Kafka 3.8 (KRaft), topic init (3 partitions), MongoDB 7, Spark 3.5.3 container |
| `mongo-init/init.js` | Creates the collections and indexes on first start |
| `data/make_sample.py` | Cuts the first N rows of `2019-Oct.csv` |
| `producer/producer.py` | Replays the sample into Kafka; rate and flash sale controlled from MongoDB |
| `spark/src/main/scala/shopflow/` | `StreamingJob` (3 streaming queries), `InsightsJob` (Spark SQL), `ProductCatalogJob`, `SketchEval`, `CountMinSketch`, `Config`, `Events`, `MongoIO` |
| `dashboard/app.py`, `style.css`, `cms.py` | Streamlit interface, its styles, and the Count-Min Sketch used by the sketch lab |
| `scripts/` | `benchmark_rates.py` (throughput/latency), `plot_eval.py` and `draw_architecture.py` (paper figures) |
| `results/` | CSV results of the evaluation |
| `paper/` | LaTeX source of the demo paper, `paper/figures/` its figures |

## Requirements

* Docker Desktop (runs Kafka, MongoDB and Spark — nothing else to install for them)
* Python 3.10+ (`pip install -r requirements.txt`)
* To build the Spark jar: sbt (or IntelliJ with the Scala plugin), **or** Docker only (step 3, option B)

## How to run

All commands are run from the repository folder.

**1. Data** — download `2019-Oct.csv` from the REES46 dataset (Kaggle: *eCommerce behavior data from multi
category store*) and cut a 2M-row sample. Do not open and save the CSV in Excel: it turns the 19-digit IDs into `2.05E+18`.
```bash
python data/make_sample.py --input "path/to/2019-Oct.csv" --rows 2000000 --out data/sample.csv
python data/make_sample.py --input "path/to/2019-Oct.csv" --rows 50000   --out data/sample_small.csv
```

**2. Infrastructure**
```bash
docker compose up -d
docker compose logs kafka-init        # should show: Topic: shop-events  PartitionCount: 3
```

**3. Build the Spark jar** → `spark/target/shopflow.jar`
```bash
# option A: sbt installed (or "sbt package" from IntelliJ's sbt shell)
cd spark && sbt package && cd ..
# option B: Docker only
docker run --rm -v "${PWD}/spark:/app" -w /app sbtscala/scala-sbt:eclipse-temurin-17.0.4_1.7.1_2.12.16 sbt package
```

**4. Python packages**
```bash
pip install -r requirements.txt
```

**5. Product catalogue** (Spark SQL batch job, once; the first run downloads the Kafka/MongoDB connectors)
```bash
docker exec -it shopflow-spark bash /app/submit.sh ProductCatalogJob --input /data/sample.csv
```

**6. Start the pipeline** — one terminal each:
```bash
docker exec -it shopflow-spark bash /app/submit.sh StreamingJob          # terminal 1 (Spark UI: http://localhost:4040)
python producer/producer.py --file data/sample.csv --rate 300   # terminal 2
streamlit run dashboard/app.py                                   # terminal 3 -> http://localhost:8501
```
StreamingJob also runs the Spark SQL insights (InsightsJob) every 60 s on a second thread, so only one
Spark JVM is needed.

**7. Reproduce the evaluation**
```bash
docker exec -it shopflow-spark bash /app/submit.sh SketchEval --input /data/sample.csv --out /results
python scripts/benchmark_rates.py --rates 300 1000 3000      # while step 6 is running
python scripts/plot_eval.py                                   # -> paper/figures/fig_cms.pdf
python scripts/draw_architecture.py                           # -> paper/figures/fig_architecture.pdf
```

Stop everything with `Ctrl+C` in the terminals and `docker compose down`.

## Design decisions

| Decision | Value | Why |
|---|---|---|
| Kafka partitions | 3 | Lets Spark read with 3 parallel tasks; enough for a single-broker laptop setup |
| Partition key | `product_id` | All events of a product land in one partition, in order, so a product's views, carts and purchases are read by the same Spark task. The windowed aggregation groups by product, so this key matches the grouping. With ~80k products, hashing spreads the load almost evenly over the 3 partitions (check with the command below). Trade-off: a very hot product (flash sale) sends all its events to one partition, visible in the demo. Keying by `user_session` would spread better but split each product across partitions |
| Event time | stamped by the producer (`now`) | The replayed stream behaves like a live store; the original time is kept in `orig_time` |
| Window / slide | 5 min / 1 min | 5 minutes holds enough events per product to compare ratios; sliding every minute updates the dashboard each minute |
| State store | RocksDB | Window state lives off the JVM heap and spills to disk |
| Memory budget | Docker ~4 GB: Spark driver 1.5 GB, Kafka heap 512 MB, MongoDB cache 256 MB | First runs with default settings (two Spark JVMs of 2 GB, MongoDB cache ~1.4 GB) exhausted Docker memory |
| Watermark | 2 min | Events arrive within seconds (local Kafka); 2 min tolerates producer pauses and restarts while keeping only ~7 windows of state |
| Output mode | update | Only windows that changed are written; each micro-batch upserts by `_id = product_id_windowStart` |
| Trigger | 5 s | End-to-end latency of a few seconds, small number of MongoDB writes |
| Sink | MongoDB via `foreachBatch` + MongoDB Spark Connector | Idempotent upserts (replay after a failure rewrites the same `_id`) |
| HyperLogLog | `approx_count_distinct(user_id, rsd = 0.05)` | p = ⌈2·log2(1.106/0.05)⌉ = 9, m = 512 registers, 416 B per (product, window), standard error 1.04/√512 = 4.6 %. A first run with rsd 0.02 (4096 registers, 3.3 KB per group) grew the state to 540 MB and crashed the driver: Spark's HLL++ is always dense, so with ~100k groups precision must be chosen with the number of groups in mind |
| Count-Min Sketch | ε = 0.001, δ = 0.01 | w = ⌈e/ε⌉ = 2719, d = ⌈ln(1/δ)⌉ = 5 → 13,595 counters = 106 KB per window, whatever the number of products; error ≤ 0.1 % of the window's views with 99 % probability |

Check how evenly the events are spread over the 3 partitions (message count per partition):
```bash
docker exec shopflow-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic shop-events
```

### Streaming and batch analytics
* **Streaming** (Structured Streaming): per-product windowed counts, HyperLogLog, Count-Min Sketch, latency metrics.
* **Batch** (Spark SQL on the data stored in MongoDB): `InsightsJob` reads the last hour of `product_windows`,
  joins it with the `products` catalogue and computes low conversion, estimated unconverted cart value and the funnels
  per category and brand. `ProductCatalogJob` (cleaning) and `SketchEval` (sketch accuracy) are batch jobs on the CSV.

### Notes on the metrics
* **Estimated unconverted cart value** = value of all add-to-cart events − value of all purchases, per product and
  hour. Cart and purchase events are not matched by user or session, so it is an estimate, not a count of abandoned carts.
* The difference is taken **per product and floored at 0** before summing. In REES46 many purchases have no
  add-to-cart event, so a store-wide difference would let those purchases cancel other products' unbought carts.
* **Exact distinct users** are not kept in the stream: that would store every user id, which is exactly what
  HyperLogLog avoids. `SketchEval` compares HLL with the exact count offline (`results/hll_eval.csv`).
* **Top-K with Count-Min Sketch**: the sketch bounds the error of each count, but the bounded candidate list
  (4K items) is not guaranteed to contain every true top-K item. `SketchEval` therefore measures recall@K per
  window (`results/topk_eval.csv`), and the dashboard shows the streaming top-10 recall live.

## Demo scenarios
1. **Trending product** — start a flash sale (40 extra views/s) for an ordinary product. The live figures rise
   within seconds, and after the next window slide it appears in the *Selling fast* tab at many times its usual level.
2. **Low cart conversion** — start a flash sale with *Share who add it to the cart* = 0. The product gets many
   views and no carts; after the next Spark SQL refresh (≤ 60 s) it appears in the *Products to fix* tab.
3. **Count-Min Sketch size** — in *How it works → Sketch lab*, narrow the width from 2719 to 200 columns:
   memory drops, the over-count grows and the top-10 starts to change.

### MongoDB schema
* `products` — one document per product; category and brand are **embedded** (small, never change, always read with the product).
* `product_windows` — one document per (product, window); refers to the product by `product_id` (**referenced**: thousands of windows per product, so the catalogue fields are not copied into each one). Indexes: `{window_end: -1}` (dashboard: latest windows) and `{product_id: 1, window_end: -1}` (history of a product).
* `heavy_hitters` — one document per window with the top-20 array **embedded** (always read as a whole).
* `insight_*`, `funnel_*`, `insight_summary` — small tables rewritten by the Spark SQL job.
* `stream_metrics` — one document per micro-batch (rows, latency).
* `control` — rate / pause / flash-sale documents written by the dashboard and read by the producer.

## Acknowledgement
Parts of the code were written with the help of an AI assistant (Claude, Anthropic); this is acknowledged in the paper.
