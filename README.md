# ShopFlow

Big Data Analytics (489124) course project, An-Najah National University, Winter 2026.
Sara Oraib Hamarsheh (12557763). Supervised by Dr. Hamed Abdelhaq.

ShopFlow is a live dashboard for an online store owner. It shows which products are selling fast,
which products get many views but no carts, and how much money is left in carts that were not bought.

![ShopFlow dashboard, Overview tab](docs/overview.png)

## How it works

1. A Python producer reads the REES46 e-commerce dataset and sends the events to Kafka as if they were
   happening now (topic `shop-events`, 3 partitions, key = `product_id`).
2. Spark Structured Streaming (Scala) reads Kafka and counts every product in 5-minute windows that
   move every minute, with a 2-minute watermark.
3. It also keeps a Count-Min Sketch (most viewed products) and HyperLogLog (number of different shoppers).
4. The results are saved in MongoDB with the MongoDB Spark Connector.
5. Every minute, Spark SQL joins the saved windows with the product list and calculates the insights.
6. A Streamlit dashboard reads MongoDB. From its sidebar you can change the number of visitors,
   close the shop, or start a flash sale, and the producer reacts within a second.
7. In the "Find a product" tab you can pick one product and see its views, carts, orders and
   revenue for the last hour (this uses the `{product_id, window_end}` index in MongoDB).

## What you need

- Docker Desktop
- Python 3.10 or newer
- The file `2019-Oct.csv` from the Kaggle dataset
  "eCommerce behavior data from multi category store" (REES46)

## How to run

All commands are run inside the project folder.

Make a 2-million-row sample from the dataset (don't open the CSV in Excel, it breaks the ids):

```
python data/make_sample.py --input "path/to/2019-Oct.csv" --rows 2000000 --out data/sample.csv
```

A small 50,000-row sample is already in `data/sample_small.csv` if you only want to try it.

Start Kafka, MongoDB and Spark:

```
docker compose up -d
```

Build the Spark jar (only the first time, or after changing the Scala code):

```
docker run --rm -v "${PWD}/spark:/app" -w /app sbtscala/scala-sbt:eclipse-temurin-17.0.4_1.7.1_2.12.16 sbt package
```

Install the Python packages:

```
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Load the product list into MongoDB (once):

```
docker exec -it shopflow-spark bash /app/submit.sh ProductCatalogJob --input /data/sample.csv
```

Then open three terminals:

```
docker exec -it shopflow-spark bash /app/submit.sh StreamingJob
python producer/producer.py --file data/sample.csv --rate 300
python -m streamlit run dashboard/app.py
```

The dashboard opens at http://localhost:8501. The "Selling fast" alerts start after about 5 minutes.

To stop everything press Ctrl+C in each terminal and run `docker compose down`.

## Project folders

- `producer/` sends the events to Kafka
- `spark/` the Scala code: streaming job, Spark SQL insights, product list, sketch evaluation
- `dashboard/` the Streamlit dashboard
- `mongo-init/` creates the MongoDB indexes
- `scripts/` scripts for the speed test and the paper figures
- `results/` the measured results (CSV)
- `paper/` the demo paper (LaTeX) and its figures

## Results

Measured on my laptop with the 2M-event sample:

- The Count-Min Sketch uses 106 KB per window instead of at least 1.27 MB for exact counting,
  and in each 5-minute window it found on average 9.96 of the real top 10 products.
- HyperLogLog had about 2.6% error using 416 bytes per product.
- The pipeline handled about 2,600 events per second with a median delay under 4 seconds.

To repeat the measurements:

```
docker exec -it shopflow-spark bash /app/submit.sh SketchEval --input /data/sample.csv --out /results
python scripts/benchmark_rates.py --rates 300 1000 3000
python scripts/plot_eval.py
```

More details are in the paper: `paper/ShopFlow - Paper.pdf`.

## Note

I used an AI assistant (Claude) to help with parts of the code and the text.
