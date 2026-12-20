package shopflow

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

// Spark SQL part: reads the saved windows from MongoDB and calculates the insights.
// StreamingJob calls runOnce() every minute.
// Note: windows overlap (each event is in 5 windows), so for totals I only take the windows
// that start at 10:00, 10:05, 10:10 ... because these do not overlap.
object InsightsJob {

  // columns we need from product_windows
  private val windowSchema = new StructType()
    .add("product_id", LongType).add("window_start", TimestampType).add("window_end", TimestampType)
    .add("views", LongType).add("carts", LongType).add("purchases", LongType)
    .add("cart_value", DoubleType).add("purchase_value", DoubleType)

  // the product list does not change, so read it once and cache it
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
    // only the last hour (MongoDB uses the window_end index for this)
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

  // the SQL queries
  def compute(spark: SparkSession, windows: DataFrame, productsDf: DataFrame,
              cfg: Config): Map[String, DataFrame] = {
    windows.createOrReplaceTempView("pw")
    productsDf.createOrReplaceTempView("products")

    // totals per product in the last hour
    spark.sql(
      """
        |SELECT product_id,
        |       sum(views) AS views, sum(carts) AS carts, sum(purchases) AS purchases,
        |       sum(cart_value) AS cart_value, sum(purchase_value) AS purchase_value
        |FROM pw
        |WHERE minute(window_start) % 5 = 0
        |GROUP BY product_id
        |""".stripMargin).createOrReplaceTempView("totals")

    // join with the product list (category, brand, price)
    // unconverted = cart value - purchase value, not below 0
    spark.sql(
      """
        |SELECT t.*,
        |       greatest(t.cart_value - t.purchase_value, 0) AS unconverted,
        |       p.category_code, coalesce(p.category_top, 'unknown') AS category_top,
        |       coalesce(p.brand, 'unknown') AS brand, p.price
        |FROM totals t LEFT JOIN products p ON t.product_id = p.product_id
        |""".stripMargin).createOrReplaceTempView("enriched")
    spark.catalog.cacheTable("enriched")   // used by all the queries below

    // 1) many views, almost no carts
    val lowConversion = spark.sql(
      s"""
        |SELECT product_id AS _id, product_id, brand, category_code, price, views, carts, purchases,
        |       round(carts / views, 4) AS view_to_cart
        |FROM enriched
        |WHERE views >= ${cfg.minViews}
        |ORDER BY view_to_cart ASC, views DESC
        |LIMIT 100
        |""".stripMargin)

    // 2) most money left in carts
    val abandoned = spark.sql(
      """
        |SELECT product_id AS _id, product_id, brand, category_code, price, carts, purchases,
        |       round(unconverted, 2) AS waiting_value
        |FROM enriched
        |WHERE carts > 0
        |ORDER BY waiting_value DESC
        |LIMIT 100
        |""".stripMargin)

    // 3) funnel per category / brand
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

    // 4) summary for the "last hour" numbers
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
