package shopflow

// All the settings of the project.
// You can change any of them when running a job, e.g. --window "10 minutes"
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
    hllRsd: Double          = 0.05,   // HLL error 5% (p = 9, 416 bytes)
    cmsEps: Double          = 0.001,  // CMS error
    cmsDelta: Double        = 0.01,   // CMS failure probability
    topK: Int               = 20,     // top products per window
    // batch jobs
    input: String           = "/data/sample.csv",
    out: String             = "/results",
    insightsSeconds: Int    = 60,     // run the insights every 60 s
    minViews: Int           = 20      // min views for "low conversion"
)

object Config {
  def fromArgs(args: Array[String]): Config = {
    // turn "--window 10 minutes" into Map("window" -> "10 minutes")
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
