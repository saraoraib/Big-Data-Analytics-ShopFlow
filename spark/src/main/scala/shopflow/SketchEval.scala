package shopflow

import java.io.{File, PrintWriter}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

/** Offline evaluation of the two sketches against exact answers (paper: "Performance highlights").
  * Writes results/hll_eval.csv and results/cms_eval.csv; scripts/plot_eval.py draws the figures.
  *   spark-submit --class shopflow.SketchEval ... shopflow.jar --input /data/sample.csv --out /results */
object SketchEval {

  private def timed[T](f: => T): (T, Long) = { val t0 = System.nanoTime(); val r = f; (r, (System.nanoTime() - t0) / 1000000) }

  private def writeCsv(path: String, header: String, rows: Seq[String]): Unit = {
    new File(path).getParentFile.mkdirs()
    val pw = new PrintWriter(path)
    try { pw.println(header); rows.foreach(pw.println) } finally pw.close()
    println(s"[SketchEval] wrote $path")
  }

  def main(args: Array[String]): Unit = {
    val cfg   = Config.fromArgs(args)
    val spark = SparkSession.builder.appName("ShopFlow-SketchEval").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    val events = ProductCatalogJob.readClean(spark, cfg.input)
      .withColumn("win", window(col("ts"), "5 minutes"))   // same window length as the stream
      .cache()
    println(s"[SketchEval] events: ${events.count()}")

    hll(events, cfg)
    cms(events, cfg)
    topK(events, cfg)
    spark.stop()
  }

  // ------------------------------------------------------------------ HyperLogLog++
  // Groups = (product, 5-minute window), like the streaming query. HLL++ precision
  // p = ceil(2 * log2(1.106 / rsd)), m = 2^p registers of 6 bits, standard error ~ 1.04 / sqrt(m).
  def hll(events: DataFrame, cfg: Config): Unit = {
    val (exact, exactMs) = timed {
      val df = events.groupBy("product_id", "win").agg(countDistinct("user_id").as("exact")).cache()
      df.count(); df
    }
    val exactBytesAvg = exact.agg(avg(col("exact") * 8)).first().getDouble(0) // >= 8 bytes per stored id

    val rows = Seq(0.01, 0.02, 0.05, 0.1, 0.2).map { rsd =>
      val p     = math.ceil(2.0 * math.log(1.106 / rsd) / math.log(2)).toInt
      val m     = 1 << p
      val bytes = (m / 10 + 1) * 8              // Spark packs 10 six-bit registers per 64-bit word
      val (approx, ms) = timed {
        val df = events.groupBy("product_id", "win").agg(approx_count_distinct("user_id", rsd).as("approx")).cache()
        df.count(); df
      }
      val err = exact.join(approx, Seq("product_id", "win"))
        .withColumn("rel", abs(col("approx") - col("exact")) / col("exact"))
      // small groups are counted almost exactly by HLL++ (sparse mode), so also report groups >= 50 users
      val all = err.agg(avg("rel"), expr("percentile_approx(rel, 0.95)"), max("rel"), count(lit(1))).first()
      val big = err.filter(col("exact") >= 50)
        .agg(avg("rel"), expr("percentile_approx(rel, 0.95)"), count(lit(1))).first()
      approx.unpersist()
      def d(x: Any) = Option(x).map(_.toString).getOrElse("")
      Seq(rsd, p, m, bytes, f"${1.04 / math.sqrt(m)}%.5f", d(all.get(0)), d(all.get(1)), d(all.get(2)),
          d(all.get(3)), d(big.get(0)), d(big.get(1)), d(big.get(2)), ms, exactMs, f"$exactBytesAvg%.1f").mkString(",")
    }
    writeCsv(s"${cfg.out}/hll_eval.csv",
      "rsd,precision_p,registers_m,bytes_per_sketch,theory_std_err,mean_rel_err,p95_rel_err,max_rel_err,groups," +
      "mean_rel_err_ge50,p95_rel_err_ge50,groups_ge50,approx_ms,exact_ms,exact_bytes_per_group", rows)
  }

  // ------------------------------------------------------------------ Count-Min Sketch
  // Views per product over the whole sample. w = ceil(e/eps), d = ceil(ln(1/delta)).
  def cms(events: DataFrame, cfg: Config): Unit = {
    val spark = events.sparkSession
    import spark.implicits._
    val views = events.filter(col("event_type") === "view").select("product_id").as[Long].cache()
    val n = views.count()

    val (exactArr, exactMs) = timed(views.groupBy("product_id").count().as[(Long, Long)].collect())
    val exact      = exactArr.toMap
    val trueTop10  = exactArr.sortBy(-_._2).take(10).map(_._1).toSet
    val trueTop100 = exactArr.sortBy(-_._2).take(100)
    val exactBytes = exact.size.toLong * 16 // >= 16 bytes per (id, count) pair, real hash maps use 3-5x more
    val delta = cfg.cmsDelta

    val rows = Seq(0.05, 0.01, 0.005, 0.002, 0.001, 0.0005).flatMap { eps =>
      val w = CountMinSketch.width(eps); val d = CountMinSketch.depth(delta)
      // build one sketch per partition, then merge: this is how the sketch scales out
      val (table, ms) = timed {
        views.mapPartitions { it =>
          val t = new Array[Long](w * d); it.foreach(x => CountMinSketch.add(t, w, d, x)); Iterator(t)
        }.reduce((a: Array[Long], b: Array[Long]) => CountMinSketch.merge(a, b))
      }
      val ours = metrics(exact, trueTop10, trueTop100, n, eps, id => CountMinSketch.estimate(table, w, d, id))

      // Spark's built-in sketch with the same eps (its width is ceil(2/eps), depth from confidence)
      val (sk, sparkMs) = timed(views.toDF("product_id").stat.countMinSketch("product_id", eps, 1 - delta, 42))
      val spk = metrics(exact, trueTop10, trueTop100, n, eps, id => sk.estimateCount(id))
      val spkBytes = { val bo = new java.io.ByteArrayOutputStream(); sk.writeTo(bo); bo.size() }

      Seq(
        Seq("shopflow", eps, delta, w, d, CountMinSketch.memoryBytes(w, d), ms) ++ ours ++ Seq(exactBytes, exactMs, n),
        Seq("spark_builtin", eps, delta, sk.width(), sk.depth(), spkBytes, sparkMs) ++ spk ++ Seq(exactBytes, exactMs, n)
      ).map(_.mkString(","))
    }
    writeCsv(s"${cfg.out}/cms_eval.csv",
      "impl,eps,delta,width,depth,memory_bytes,build_ms,mean_abs_err,max_abs_err,within_bound,top100_mean_rel_err," +
      "top10_recall,exact_memory_bytes,exact_ms,total_views", rows)
  }

  // ------------------------------------------------------------------ Top-K from the streaming aggregator
  // The CMS bounds the error of each COUNT; it does not guarantee that the bounded candidate list
  // (4K items) keeps every true top-K product. So we run the exact aggregator used in the stream
  // (CmsTopKAggregator) on every 5-minute window and measure recall@K against the exact top-K.
  def topK(events: DataFrame, cfg: Config): Unit = {
    val views = events.filter(col("event_type") === "view").cache()
    // exact top-K per window
    val exactTop = views.groupBy("win", "product_id").count()
      .withColumn("rk", row_number().over(org.apache.spark.sql.expressions.Window
        .partitionBy("win").orderBy(desc("count"), col("product_id"))))
    val rows = for (eps <- Seq(0.01, 0.002, 0.001); k <- Seq(10, 20)) yield {
      val w = CountMinSketch.width(eps); val d = CountMinSketch.depth(cfg.cmsDelta)
      val agg = udaf(new CmsTopKAggregator(w, d, k))
      val (sk, ms) = timed {
        val df = views.groupBy("win").agg(agg(col("product_id")).as("hh"))
          .select(col("win"), col("hh.top.product_id").as("ids")).cache()
        df.count(); df
      }
      // ties: any product whose exact count equals the K-th count is an equally correct answer
      val kth   = exactTop.filter(col("rk") === k).select(col("win"), col("count").as("kth"))
      val truth = exactTop.join(kth, "win").filter(col("count") >= col("kth"))
        .groupBy("win").agg(collect_set("product_id").as("truth"))
      val r = sk.join(truth, "win")
        .withColumn("hit", least(size(array_intersect(col("ids"), col("truth"))), lit(k)))
        .withColumn("recall", col("hit") / lit(k.toDouble))
        .agg(avg("recall"), min("recall"), avg(when(col("recall") === 1.0, 1.0).otherwise(0.0)), count(lit(1)))
        .first()
      sk.unpersist()
      Seq(eps, k, 4 * k, w, d, f"${r.getDouble(0)}%.4f", f"${r.getDouble(1)}%.4f", f"${r.getDouble(2)}%.4f",
          r.getLong(3), ms).mkString(",")
    }
    writeCsv(s"${cfg.out}/topk_eval.csv",
      "eps,k,candidates,width,depth,mean_recall,min_recall,share_windows_perfect,windows,ms", rows)
  }

  /** mean/max absolute error over all products, share within eps*N, relative error on the top 100, top-10 recall */
  private def metrics(exact: Map[Long, Long], top10: Set[Long], top100: Array[(Long, Long)],
                      n: Long, eps: Double, est: Long => Long): Seq[String] = {
    val errs  = exact.iterator.map { case (id, c) => est(id) - c }.toArray
    val bound = eps * n
    val estTop10 = exact.keysIterator.map(id => id -> est(id)).toArray.sortBy(-_._2).take(10).map(_._1).toSet
    Seq(
      f"${errs.sum.toDouble / errs.length}%.3f",
      errs.max.toString,
      f"${errs.count(_ <= bound).toDouble / errs.length}%.5f",
      f"${top100.map { case (id, c) => (est(id) - c).toDouble / c }.sum / top100.length}%.5f",
      f"${(estTop10 & top10).size / 10.0}%.2f"
    )
  }
}
