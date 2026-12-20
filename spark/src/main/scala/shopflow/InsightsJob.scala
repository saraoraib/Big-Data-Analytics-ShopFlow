package shopflow

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Batch analytics with Spark SQL over the windows the streaming job stored in MongoDB.
  * StreamingJob calls runOnce() every minute; it rewrites the insight collections the dashboard shows.
  *
  * The windows slide every minute, so each event is counted in 5 windows. To get correct totals we
  * keep only windows that start on a multiple of 5 minutes (10:00, 10:05, ...): they do not overlap. */
object InsightsJob {

  // The fields of product_windows that the insights need
  private val windowSchema = new StructType()
    .add("product_id", LongType).add("window_start", TimestampType).add("window_end", TimestampType)
    .add("views", LongType).add("carts", LongType).add("purchases", LongType)
    .add("cart_value", DoubleType).add("purchase_value", DoubleType)

  // The product catalogue does not change while the stream runs: read it once and keep it in memory.
  private var productsCache: DataFrame = _

  private def products(spark: SparkSession, cfg: Config): DataFrame = {
    if (productsCache == null)
      productsCache = MongoIO.read(spark, cfg, "products")
        .select("product_id", "category_code", "category_top", "brand", "price")
        .cache()
    productsCache
  }

  def runOnce(spark: SparkSession, cfg: Config): Unit = {
    val t0 = System.currentTimeMillis()
    // The connector sends this filter to MongoDB, which uses the window_end index:
    // only the last hour of windows reaches Spark.
    val lastHour = MongoIO.read(spark, cfg, "product_windows", windowSchema)
      .filter(col("window_end") >= lit(new java.sql.Timestamp(t0 - 60 * 60 * 1000L)))
      .select("product_id", "window_start", "views", "carts", "purchases", "cart_value", "purchase_value")

    val out = compute(spark, lastHour, products(spark, cfg), cfg)
    for (name <- Seq("insight_low_conversion", "insight_abandoned", "funnel_category", "funnel_brand"))
      MongoIO.write(out(name), cfg, name, mode = "overwrite")
    MongoIO.write(out("insight_summary"), cfg, "insight_summary")
    spark.catalog.uncacheTable("enriched")
    println(s"[Insights] Spark SQL refresh in ${System.currentTimeMillis() - t0} ms")
  }

  /** The Spark SQL part. Input: windows of the last hour + product catalogue. */
  def compute(spark: SparkSession, windows: DataFrame, productsDf: DataFrame,
              cfg: Config): Map[String, DataFrame] = {
    windows.createOrReplaceTempView("pw")
    productsDf.createOrReplaceTempView("products")

    // Totals per product over the last hour (non-overlapping windows only)
    spark.sql(
      """
        |SELECT product_id,
        |       sum(views) AS views, sum(carts) AS carts, sum(purchases) AS purchases,
        |       sum(cart_value) AS cart_value, sum(purchase_value) AS purchase_value
        |FROM pw
        |WHERE minute(window_start) % 5 = 0
        |GROUP BY product_id
        |""".stripMargin).createOrReplaceTempView("totals")

    // Add category, brand and price from the catalogue.
    // unconverted = cart value that did not turn into purchases, never below 0 (see README).
    spark.sql(
      """
        |SELECT t.*,
        |       greatest(t.cart_value - t.purchase_value, 0) AS unconverted,
        |       p.category_code, coalesce(p.category_top, 'unknown') AS category_top,
        |       coalesce(p.brand, 'unknown') AS brand, p.price
        |FROM totals t LEFT JOIN products p ON t.product_id = p.product_id
        |""".stripMargin).createOrReplaceTempView("enriched")
    spark.catalog.cacheTable("enriched")   // used by the 5 queries below

    // (1) Viewed a lot, almost never added to cart
    val lowConversion = spark.sql(
      s"""
        |SELECT product_id AS _id, product_id, brand, category_code, price, views, carts, purchases,
        |       round(carts / views, 4) AS view_to_cart
        |FROM enriched
        |WHERE views >= ${cfg.minViews}
        |ORDER BY view_to_cart ASC, views DESC
        |LIMIT 100
        |""".stripMargin)

    // (2) Products with the most cart value not bought
    val abandoned = spark.sql(
      """
        |SELECT product_id AS _id, product_id, brand, category_code, price, carts, purchases,
        |       round(unconverted, 2) AS waiting_value
        |FROM enriched
        |WHERE carts > 0
        |ORDER BY waiting_value DESC
        |LIMIT 100
        |""".stripMargin)

    // (3) Funnel per category or brand: where do shoppers leave?
    def funnel(dim: String) = spark.sql(
      s"""
        |SELECT $dim AS _id, $dim AS name,
        |       sum(views) AS views, sum(carts) AS carts, sum(purchases) AS purchases,
        |       round(sum(unconverted), 2) AS waiting_value,
        |       round(sum(purchase_value), 2) AS revenue
        |FROM enriched
        |GROUP BY $dim
        |ORDER BY views DESC
        |LIMIT 30
        |""".stripMargin)

    // (4) One summary document for the dashboard's "last hour" figures
    val summary = spark.sql(
      """
        |SELECT 'latest' AS _id,
        |       sum(views) AS views, sum(carts) AS carts, sum(purchases) AS purchases,
        |       round(sum(unconverted), 2) AS waiting_value,
        |       round(sum(purchase_value), 2) AS revenue
        |FROM enriched
        |""".stripMargin)

    Map(
      "insight_low_conversion" -> lowConversion,
      "insight_abandoned"      -> abandoned,
      "funnel_category"        -> funnel("category_top"),
      "funnel_brand"           -> funnel("brand"),
      "insight_summary"        -> summary
    ).map { case (name, df) => name -> df.withColumn("computed_at", current_timestamp()) }
  }
}
