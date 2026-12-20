package shopflow

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, Trigger}

// Main streaming job: Kafka -> Spark -> MongoDB
// Q1 product_windows: counts per product in sliding windows + HyperLogLog
// Q2 heavy_hitters: top products per window with the Count-Min Sketch
// Q3 stream_metrics: rows and latency of each micro-batch
// Another thread runs the Spark SQL insights every minute.
object StreamingJob {

  private def isType(t: String): Column  = col("event_type") === t
  private def countOf(t: String): Column = sum(when(isType(t), 1L).otherwise(0L))
  private def valueOf(t: String): Column = round(sum(when(isType(t), col("price")).otherwise(0.0)), 2)

  // Q1: 5 min windows, slide 1 min, watermark 2 min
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
        approx_count_distinct(col("user_id"), cfg.hllRsd).as("users_hll"),  // distinct users (HLL)
        max(col("ts")).as("last_event_ts"))
      .select(
        concat_ws("_", col("product_id"), unix_timestamp(col("window.start"))).as("_id"),
        col("*"),
        col("window.start").as("window_start"),
        col("window.end").as("window_end"))
      .drop("window")

  // Q2: top products per window using the CMS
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

  // Q3: number of events in the batch and their age in ms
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
    // keep the state in RocksDB (the default store ran out of memory)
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

    // starts a query that writes each batch to MongoDB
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

    // print the speed and state size of each query every 30 s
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

    // run the insights in the same app (saves memory, Docker has only ~4 GB)
    val insights = new Thread(() => {
      Thread.sleep(60000) // wait for the first windows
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
