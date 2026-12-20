package shopflow

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/** The JSON record the producer sends to Kafka. */
object Events {

  val schema: StructType = new StructType()
    .add("event_time", LongType)       // epoch milliseconds, set by the producer to "now"
    .add("event_type", StringType)     // view | cart | purchase
    .add("product_id", LongType)
    .add("category_id", LongType)
    .add("category_code", StringType)
    .add("brand", StringType)
    .add("price", DoubleType)
    .add("user_id", LongType)
    .add("user_session", StringType)
    .add("orig_time", StringType)      // original time in the REES46 file
    .add("synthetic", BooleanType)     // true for events added by a flash sale

  /** Kafka rows (value = JSON bytes) -> one column per field + the event-time column `ts`. */
  def fromKafka(kafka: DataFrame): DataFrame =
    kafka
      .select(from_json(col("value").cast("string"), schema).as("e"))
      .select("e.*")
      .filter(col("product_id").isNotNull && col("event_type").isin("view", "cart", "purchase"))
      .withColumn("ts", timestamp_millis(col("event_time")))
}
