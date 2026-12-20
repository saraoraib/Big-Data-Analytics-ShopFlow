package shopflow

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

// The JSON event that the producer sends to Kafka
object Events {

  val schema: StructType = new StructType()
    .add("event_time", LongType)       // time in ms (now)
    .add("event_type", StringType)     // view | cart | purchase
    .add("product_id", LongType)
    .add("category_id", LongType)
    .add("category_code", StringType)
    .add("brand", StringType)
    .add("price", DoubleType)
    .add("user_id", LongType)
    .add("user_session", StringType)
    .add("orig_time", StringType)      // time in the original file
    .add("synthetic", BooleanType)     // true if it comes from a flash sale

  // read the JSON from Kafka and add the event time column ts
  def fromKafka(kafka: DataFrame): DataFrame =
    kafka
      .select(from_json(col("value").cast("string"), schema).as("e"))
      .select("e.*")
      .filter(col("product_id").isNotNull && col("event_type").isin("view", "cart", "purchase"))
      .withColumn("ts", timestamp_millis(col("event_time")))
}
