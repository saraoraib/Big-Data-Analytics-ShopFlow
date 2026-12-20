package shopflow

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types.StructType

/** Reading and writing MongoDB collections with the MongoDB Spark Connector. */
object MongoIO {

  /** Without a schema the connector guesses the columns from a sample of documents.
    * With a schema it reads exactly those columns (and works even while the collection is still empty). */
  def read(spark: SparkSession, cfg: Config, collection: String, schema: StructType = null): DataFrame = {
    val reader = spark.read.format("mongodb")
      .option("connection.uri", cfg.mongoUri)
      .option("database", cfg.db)
      .option("collection", collection)
    if (schema == null) reader.load() else reader.schema(schema).load()
  }

  /** mode "append": documents with an existing `_id` are replaced (upsert), new ones are inserted.
    * mode "overwrite": the collection is emptied first (used for the small insight tables). */
  def write(df: DataFrame, cfg: Config, collection: String, mode: String = "append"): Unit =
    df.write.format("mongodb")
      .mode(mode)
      .option("connection.uri", cfg.mongoUri)
      .option("database", cfg.db)
      .option("collection", collection)
      .save()
}
