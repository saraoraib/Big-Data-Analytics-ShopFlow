package shopflow

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, Trigger}

/** Kafka -> Spark Structured Streaming -> MongoDB.
  * Three streaming queries read the same Kafka topic:
  *   Q1 product_windows : counts per product in sliding windows (+ HyperLogLog distinct shoppers)
  *   Q2 heavy_hitters   : most viewed products per window with a Count-Min Sketch
  *   Q3 stream_metrics  : rows and latency of every micro-batch
  * A second thread runs the Spark SQL insights (InsightsJob) every minute. */
object StreamingJob {

  private def isType(t: String): Column  = col("event_type") === t
  private def countOf(t: String): Column = sum(when(isType(t), 1L).otherwise(0L))
  private def valueOf(t: String): Column = round(sum(when(isType(t), col("price")).otherwise(0.0)), 2)

  /** Q1: per product, 5-minute windows sliding every minute, 2-minute watermark. */
  def productWindows(events: DataFrame, cfg: Config): DataFrame =
    events
      .withWatermark("ts", cfg.watermark)
      .groupBy(window(col("ts"), cfg.window, cfg.slide), col("product_id"))
      .agg(
        countOf("view").as("views"),
        countOf("cart").as("carts"),
        countOf("purchase").as("purchases"),
        valueOf("cart").as("cart_value"),
        valueOf("purchase").as("purchase_value"),
        approx_count_distinct(col("user_id"), cfg.hllRsd).as("users_hll"),  // HyperLogLog++
        max(col("ts")).as("last_event_ts"))
      .select(
        concat_ws("_", col("product_id"), unix_timestamp(col("window.start"))).as("_id"),
        col("*"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end"))
      .drop("window")

  /** Q2: the most viewed products per window, from a fixed-size Count-Min Sketch. */
  def heavyHitters(events: DataFrame, cfg: Config): DataFrame = {
    val w   = CountMinSketch.width(cfg.cmsEps)
    val d   = CountMinSketch.depth(cfg.cmsDelta)
    val cms = udaf(new CmsTopKAggregator(w, d, cfg.topK))
    events
      .filter(isType("view"))
      .withWatermark("ts", cfg.watermark)
      .groupBy(window(col("ts"), cfg.window, cfg.slide))
      .agg(cms(col("product_id")).as("hh"))
      .select(
        unix_timestamp(col("window.start")).cast("string").as("_id"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("hh.top").as("top"),
        col("hh.total").as("total_views"),
        col("hh.width").as("cms_width"),
        col("hh.depth").as("cms_depth"),
        col("hh.memory_bytes").as("cms_memory_bytes"))
  }

  /** Q3: how many events a micro-batch had and how old they were when written (ms). */
  def batchStats(batch: DataFrame): DataFrame = {
    val nowMs = current_timestamp().cast("double") * 1000
    batch.agg(
      count(lit(1)).as("rows"),
      round(nowMs - avg(col("event_time")), 0).as("latency_avg_ms"),
      round(nowMs - min(col("event_time")), 0).as("latency_max_ms"))
  }

  def main(args: Array[String]): Unit = {
    val cfg   = Config.fromArgs(args)
    val spark = SparkSession.builder.appName("ShopFlow-Streaming").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "6")
    // Keep the window state in RocksDB (outside the JVM heap) instead of the default in-memory store,
    // which ran out of memory with ~100k (product, window) groups.
    spark.conf.set("spark.sql.streaming.stateStore.providerClass",
      "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")

    val events = Events.fromKafka(
      spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka)
        .option("subscribe", cfg.topic)
        .option("startingOffsets", cfg.startingOffsets)
        .option("failOnDataLoss", "false")
        .load())

    println(s"[ShopFlow] window=${cfg.window} slide=${cfg.slide} watermark=${cfg.watermark} " +
      s"trigger=${cfg.trigger} cms w=${CountMinSketch.width(cfg.cmsEps)} d=${CountMinSketch.depth(cfg.cmsDelta)}")

    /** Starts one query that writes every micro-batch to a MongoDB collection (upsert by _id). */
    def toMongo(df: DataFrame, name: String, mode: OutputMode)(prepare: (DataFrame, Long) => DataFrame) =
      df.writeStream
        .queryName(name)
        .outputMode(mode)
        .trigger(Trigger.ProcessingTime(cfg.trigger))
        .option("checkpointLocation", s"${cfg.checkpoint}/$name")
        .foreachBatch { (batch: DataFrame, batchId: Long) =>
          MongoIO.write(prepare(batch, batchId).withColumn("written_at", current_timestamp()), cfg, name)
        }
        .start()

    val q1 = toMongo(productWindows(events, cfg), "product_windows", OutputMode.Update())((b, _) => b)
    val q2 = toMongo(heavyHitters(events, cfg), "heavy_hitters", OutputMode.Update())((b, _) => b)
    val runId = System.currentTimeMillis()
    val q3 = toMongo(events, "stream_metrics", OutputMode.Append()) { (b, batchId) =>
      batchStats(b)
        .withColumn("_id", lit(s"$runId-$batchId"))
        .withColumn("trigger", lit(cfg.trigger))
        .filter(col("rows") > 0)
    }

    // Every 30 s print one line per query: rows per second in and out, and the size of its state
    val reporter = new Thread(() => {
      while (true) {
        Thread.sleep(30000)
        for (q <- Seq[StreamingQuery](q1, q2, q3); p <- Option(q.lastProgress)) {
          val stateKb = p.stateOperators.map(_.memoryUsedBytes).sum / 1024
          println(f"[${q.name}%-16s] in=${p.inputRowsPerSecond}%.0f rows/s  " +
            f"processed=${p.processedRowsPerSecond}%.0f rows/s  state=$stateKb%d KB")
        }
      }
    })
    reporter.setDaemon(true)
    reporter.start()

    // Spark SQL insights on a second thread of the same application (one JVM instead of two,
    // which matters when Docker has only ~4 GB).
    val insights = new Thread(() => {
      Thread.sleep(60000) // let the first windows arrive
      while (true) {
        try InsightsJob.runOnce(spark, cfg)
        catch { case e: Exception => println(s"[Insights] skipped: ${e.getMessage}") }
        Thread.sleep(cfg.insightsSeconds * 1000L)
      }
    })
    insights.setDaemon(true)
    insights.start()

    spark.streams.awaitAnyTermination()
  }
}
