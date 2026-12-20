package shopflow

/** All settings in one place. Any value can be changed on the command line with `--name value`,
  * for example:  submit.sh StreamingJob --window "10 minutes" */
case class Config(
    kafka: String           = "kafka:29092",
    topic: String           = "shop-events",
    startingOffsets: String = "latest",
    mongoUri: String        = "mongodb://mongo:27017",
    db: String              = "shopflow",
    checkpoint: String      = "/tmp/shopflow-checkpoints",
    // streaming design
    window: String          = "5 minutes",
    slide: String           = "1 minute",
    watermark: String       = "2 minutes",
    trigger: String         = "5 seconds",
    // probabilistic data structures
    hllRsd: Double          = 0.05,   // HyperLogLog target error -> p = 9, 512 registers, 416 B per group
    cmsEps: Double          = 0.001,  // Count-Min Sketch error (share of the window's views)
    cmsDelta: Double        = 0.01,   // Count-Min Sketch failure probability
    topK: Int               = 20,     // most viewed products kept per window
    // batch jobs
    input: String           = "/data/sample.csv",
    out: String             = "/results",
    insightsSeconds: Int    = 60,     // how often the Spark SQL insights run
    minViews: Int           = 20      // a product needs this many views to count as "low conversion"
)

object Config {
  def fromArgs(args: Array[String]): Config = {
    // "--window 10 minutes" style pairs -> Map("window" -> "10 minutes")
    val kv = args.grouped(2).collect { case Array(k, v) if k.startsWith("--") => k.drop(2) -> v }.toMap
    val d  = Config()
    def get(k: String, default: String) = kv.getOrElse(k, default)
    Config(
      kafka = get("kafka", d.kafka),
      topic = get("topic", d.topic),
      startingOffsets = get("startingOffsets", d.startingOffsets),
      mongoUri = get("mongoUri", d.mongoUri),
      db = get("db", d.db),
      checkpoint = get("checkpoint", d.checkpoint),
      window = get("window", d.window),
      slide = get("slide", d.slide),
      watermark = get("watermark", d.watermark),
      trigger = get("trigger", d.trigger),
      hllRsd = get("hllRsd", d.hllRsd.toString).toDouble,
      cmsEps = get("cmsEps", d.cmsEps.toString).toDouble,
      cmsDelta = get("cmsDelta", d.cmsDelta.toString).toDouble,
      topK = get("topK", d.topK.toString).toInt,
      input = get("input", d.input),
      out = get("out", d.out),
      insightsSeconds = get("insightsSeconds", d.insightsSeconds.toString).toInt,
      minViews = get("minViews", d.minViews.toString).toInt
    )
  }
}
