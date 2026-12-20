package shopflow

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** Batch job (Spark SQL), run once before the demo:
  * cleans the REES46 sample and writes the product catalogue to MongoDB `products`.
  *   spark-submit --class shopflow.ProductCatalogJob ... shopflow.jar --input /data/sample.csv */
object ProductCatalogJob {

  val csvSchema: StructType = new StructType()
    .add("event_time", StringType).add("event_type", StringType)
    .add("product_id", LongType).add("category_id", LongType)
    .add("category_code", StringType).add("brand", StringType)
    .add("price", DoubleType).add("user_id", LongType).add("user_session", StringType)

  /** Read + clean the raw CSV (shared with SketchEval). */
  def readClean(spark: SparkSession, path: String): DataFrame =
    spark.read.option("header", "true").schema(csvSchema).csv(path)
      .filter(col("product_id").isNotNull && col("user_id").isNotNull &&
              col("event_type").isin("view", "cart", "purchase") && col("price") >= 0)
      .withColumn("ts", to_timestamp(regexp_replace(col("event_time"), " UTC$", ""), "yyyy-MM-dd HH:mm:ss"))
      .withColumn("brand", coalesce(lower(trim(col("brand"))), lit("unknown")))
      .withColumn("category_code", coalesce(col("category_code"), lit("unknown")))

  def main(args: Array[String]): Unit = {
    val cfg   = Config.fromArgs(args)
    val spark = SparkSession.builder.appName("ShopFlow-ProductCatalog").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val products = buildCatalog(spark, readClean(spark, cfg.input))
    MongoIO.write(products, cfg, "products")
    println(s"[ShopFlow] wrote ${products.count()} products to MongoDB")
    spark.stop()
  }

  def buildCatalog(spark: SparkSession, events: DataFrame): DataFrame = {
    events.createOrReplaceTempView("events")
    // One document per product. Category and brand are EMBEDDED: they are small,
    // never change for a product and are always read together with it.
    spark.sql(
      """
        |SELECT product_id                                   AS _id,
        |       product_id,
        |       first(category_id, true)                     AS category_id,
        |       first(category_code, true)                   AS category_code,
        |       split(first(category_code, true), '\\.')[0]  AS category_top,
        |       first(brand, true)                           AS brand,
        |       round(percentile_approx(price, 0.5), 2)      AS price,
        |       sum(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) AS sample_views
        |FROM events
        |GROUP BY product_id
        |""".stripMargin)
  }
}
