package shopflow

import java.io.{File, PrintWriter}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

// Compares the sketches with the exact counts (numbers for the paper).
// Writes results/hll_eval.csv, cms_eval.csv and topk_eval.csv
// Run: submit.sh SketchEval --input /data/sample.csv --out /results
object SketchEval {

  // runs f and returns its result and the time it took in ms
  private def timed[T](f: => T): (T, Long) = {
    val start = System.currentTimeMillis()
    val result = f
    (result, System.currentTimeMillis() - start)
  }

  private def writeCsv(path: String, header: String, rows: Seq[String]): Unit = {
    new File(path).getParentFile.mkdirs()
    val out = new PrintWriter(path)
    out.println(header)
    rows.foreach(out.println)
    out.close()
    println(s"[SketchEval] wrote $path")
  }

  // turns a value into text for the CSV (empty if null)
  private def str(x: Any): String = if (x == null) "" else x.toString

  def main(args: Array[String]): Unit = {
    val cfg = Config.fromArgs(args)
    val spark = SparkSession.builder.appName("ShopFlow-SketchEval").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    // same 5 minute windows as the stream
    val events = ProductCatalogJob.readClean(spark, cfg.input)
      .withColumn("win", window(col("ts"), "5 minutes"))
      .cache()
    println(s"[SketchEval] events: ${events.count()}")

    hll(events, cfg)
    cms(events, cfg)
    topK(events, cfg)
    spark.stop()
  }

  // 1) HyperLogLog: distinct users per product and window
  //    p = ceil(2 * log2(1.106 / rsd)), m = 2^p registers, error about 1.04 / sqrt(m)
  def hll(events: DataFrame, cfg: Config): Unit = {
    // exact count
    val (exact, exactMs) = timed {
      val df = events.groupBy("product_id", "win").agg(countDistinct("user_id").as("exact")).cache()
      df.count()
      df
    }
    // exact needs at least 8 bytes per user id
    val exactBytesAvg = exact.agg(avg(col("exact") * 8)).first().getDouble(0)

    val rows = for (rsd <- Seq(0.01, 0.02, 0.05, 0.1, 0.2)) yield {
      val p = math.ceil(2.0 * math.log(1.106 / rsd) / math.log(2)).toInt
      val m = 1 << p
      val bytes = (m / 10 + 1) * 8 // Spark puts 10 registers in one 8-byte word
      val theoryErr = 1.04 / math.sqrt(m)

      // HLL count
      val (approx, approxMs) = timed {
        val df = events.groupBy("product_id", "win")
          .agg(approx_count_distinct("user_id", rsd).as("approx")).cache()
        df.count()
        df
      }

      // relative error of every group
      val err = exact.join(approx, Seq("product_id", "win"))
        .withColumn("rel", abs(col("approx") - col("exact")) / col("exact"))

      val all = err.agg(avg("rel"), expr("percentile_approx(rel, 0.95)"), max("rel"), count(lit(1))).first()
      // small groups are almost exact, so I also check groups with 50+ users
      val big = err.filter(col("exact") >= 50)
        .agg(avg("rel"), expr("percentile_approx(rel, 0.95)"), count(lit(1))).first()
      approx.unpersist()

      Seq(rsd, p, m, bytes, f"$theoryErr%.5f",
          str(all.get(0)), str(all.get(1)), str(all.get(2)), str(all.get(3)),
          str(big.get(0)), str(big.get(1)), str(big.get(2)),
          approxMs, exactMs, f"$exactBytesAvg%.1f").mkString(",")
    }

    writeCsv(s"${cfg.out}/hll_eval.csv",
      "rsd,precision_p,registers_m,bytes_per_sketch,theory_std_err,mean_rel_err,p95_rel_err,max_rel_err,groups," +
      "mean_rel_err_ge50,p95_rel_err_ge50,groups_ge50,approx_ms,exact_ms,exact_bytes_per_group", rows)
  }

  // 2) Count-Min Sketch: views per product in the whole sample,
  //  my sketch and Spark's built-in sketch with the same eps
  def cms(events: DataFrame, cfg: Config): Unit = {
    val spark = events.sparkSession
    import spark.implicits._

    val views = events.filter(col("event_type") === "view").select("product_id").as[Long].cache()
    val n = views.count()

    // exact count
    val (exactArr, exactMs) = timed(views.groupBy("product_id").count().as[(Long, Long)].collect())
    val exact = exactArr.toMap
    val sorted = exactArr.sortBy(-_._2)
    val trueTop10 = sorted.take(10).map(_._1).toSet
    val trueTop100 = sorted.take(100)
    val exactBytes = exact.size.toLong * 16 // at least 16 bytes per (id, count)
    val delta = cfg.cmsDelta

    val rows = for (eps <- Seq(0.05, 0.01, 0.005, 0.002, 0.001, 0.0005)) yield {
      val w = CountMinSketch.width(eps)
      val d = CountMinSketch.depth(delta)

      // my sketch: one table per partition, then merge the tables
      val (table, ourMs) = timed {
        views.mapPartitions { ids =>
          val t = new Array[Long](w * d)
          ids.foreach(id => CountMinSketch.add(t, w, d, id))
          Iterator(t)
        }.reduce((a, b) => CountMinSketch.merge(a, b))
      }
      val ours = metrics(exact, trueTop10, trueTop100, n, eps, id => CountMinSketch.estimate(table, w, d, id))

      // Spark's sketch
      val (sk, sparkMs) = timed(views.toDF("product_id").stat.countMinSketch("product_id", eps, 1 - delta, 42))
      val spk = metrics(exact, trueTop10, trueTop100, n, eps, id => sk.estimateCount(id))
      val bo = new java.io.ByteArrayOutputStream()
      sk.writeTo(bo)
      val sparkBytes = bo.size()

      val ourRow   = Seq("shopflow", eps, delta, w, d, CountMinSketch.memoryBytes(w, d), ourMs) ++ ours
      val sparkRow = Seq("spark_builtin", eps, delta, sk.width(), sk.depth(), sparkBytes, sparkMs) ++ spk
      Seq(ourRow, sparkRow).map(r => (r ++ Seq(exactBytes, exactMs, n)).mkString(","))
    }

    writeCsv(s"${cfg.out}/cms_eval.csv",
      "impl,eps,delta,width,depth,memory_bytes,build_ms,mean_abs_err,max_abs_err,within_bound,top100_mean_rel_err," +
      "top10_recall,exact_memory_bytes,exact_ms,total_views", rows.flatten)
  }

  // error numbers of one sketch, compared with the exact counts
  private def metrics(exact: Map[Long, Long], top10: Set[Long], top100: Array[(Long, Long)],
                      n: Long, eps: Double, est: Long => Long): Seq[String] = {
    val errors = exact.toSeq.map { case (id, c) => est(id) - c }   // over-count of every product
    val bound = eps * n                                              // the CMS promise: error <= eps * N
    val top100Err = top100.map { case (id, c) => (est(id) - c).toDouble / c }
    val estTop10 = exact.keys.toSeq.map(id => id -> est(id)).sortBy(-_._2).take(10).map(_._1).toSet

    Seq(
      f"${errors.sum.toDouble / errors.size}%.3f",                  // mean over-count
      errors.max.toString,                                           // max over-count
      f"${errors.count(_ <= bound).toDouble / errors.size}%.5f",    // share within the bound
      f"${top100Err.sum / top100Err.length}%.5f",                    // mean relative error of the top 100
      f"${(estTop10 & top10).size / 10.0}%.2f"                       // top-10 recall
    )
  }

  // 3) Top-K recall: the same aggregator as the stream, on every 5 minute window.
  //  How many of the real top K products did it find?
  def topK(events: DataFrame, cfg: Config): Unit = {
    val views = events.filter(col("event_type") === "view").cache()

    // real rank of every product in its window
    val byCount = Window.partitionBy("win").orderBy(desc("count"), col("product_id"))
    val exactRank = views.groupBy("win", "product_id").count().withColumn("rk", row_number().over(byCount))

    val rows = for (eps <- Seq(0.01, 0.002, 0.001); k <- Seq(10, 20)) yield {
      val w = CountMinSketch.width(eps)
      val d = CountMinSketch.depth(cfg.cmsDelta)
      val agg = udaf(new CmsTopKAggregator(w, d, k))

      // top K from the sketch
      val (found, ms) = timed {
        val df = views.groupBy("win").agg(agg(col("product_id")).as("hh"))
          .select(col("win"), col("hh.top.product_id").as("ids")).cache()
        df.count()
        df
      }

      // real top K. Ties: products with the same count as the K-th one also count as correct
      val kth = exactRank.filter(col("rk") === k).select(col("win"), col("count").as("kth"))
      val truth = exactRank.join(kth, "win").filter(col("count") >= col("kth"))
        .groupBy("win").agg(collect_set("product_id").as("truth"))

      // recall = correct products / K, for every window
      val r = found.join(truth, "win")
        .withColumn("hit", least(size(array_intersect(col("ids"), col("truth"))), lit(k)))
        .withColumn("recall", col("hit") / lit(k.toDouble))
        .agg(avg("recall"), min("recall"), avg(when(col("recall") === 1.0, 1.0).otherwise(0.0)), count(lit(1)))
        .first()
      found.unpersist()

      Seq(eps, k, 4 * k, w, d, f"${r.getDouble(0)}%.4f", f"${r.getDouble(1)}%.4f", f"${r.getDouble(2)}%.4f",
          r.getLong(3), ms).mkString(",")
    }

    writeCsv(s"${cfg.out}/topk_eval.csv",
      "eps,k,candidates,width,depth,mean_recall,min_recall,share_windows_perfect,windows,ms", rows)
  }
}
