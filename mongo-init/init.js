// Runs once, the first time the MongoDB container starts with an empty volume.
// Creates the indexes the dashboard and the batch job rely on.
db = db.getSiblingDB("shopflow");

// One document per (product, 5-minute window). _id = "<product_id>_<window_start_epoch>"
db.createCollection("product_windows");
db.product_windows.createIndex({ window_end: -1 });                  // "latest windows" queries (alerts, sketch lab)
db.product_windows.createIndex({ product_id: 1, window_end: -1 });   // history of one product

// One document per window with the Count-Min Sketch heavy hitters
db.createCollection("heavy_hitters");
db.heavy_hitters.createIndex({ window_end: -1 });

// Per micro-batch throughput / latency measurements
db.createCollection("stream_metrics");
db.stream_metrics.createIndex({ written_at: -1 });

// Product catalogue (category + brand embedded in each product document)
db.createCollection("products");
db.products.createIndex({ brand: 1 });
db.products.createIndex({ category_top: 1 });

// Control documents written by the dashboard and read by the producer
db.createCollection("control");
db.control.insertOne({ _id: "producer", rate: 300, paused: false });
