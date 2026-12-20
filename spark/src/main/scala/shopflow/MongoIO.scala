package shopflow

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types.StructType

// read and write MongoDB with the Spark Connector
object MongoIO {

  // if we give a schema it works even when the collection is empty
  def read(spark: SparkSession, cfg: Config, collection: String, schema: StructType = null): DataFrame = {
    val reader = spark.read.format("mongodb")
      .option("connection.uri", cfg.mongoUri)
      .option("database", cfg.db)
      .option("collection", collection)
    if (schema == null) reader.load() else reader.schema(schema).load()
  }

  // append = upsert by _id (replace if it exists)
  // overwrite = empty the collection first
  def write(df: DataFrame, cfg: Config, collection: String, mode: String = "append"): Unit =
    df.write.format("mongodb")
      .mode(mode)
      .option("connection.uri", cfg.mongoUri)
      .option("database", cfg.db)
      .option("collection", collection)
      .save()
}
