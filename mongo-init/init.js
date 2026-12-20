// Runs the first time MongoDB starts: creates the collections and indexes
db = db.getSiblingDB("shopflow");

// one document per product and window
db.createCollection("product_windows");
db.product_windows.createIndex({ window_end: -1 });                  // dashboard reads the latest windows
db.product_windows.createIndex({ product_id: 1, window_end: -1 });   // history of one product

// top products per window (CMS)
db.createCollection("heavy_hitters");
db.heavy_hitters.createIndex({ window_end: -1 });

// speed and latency of each batch
db.createCollection("stream_metrics");
db.stream_metrics.createIndex({ written_at: -1 });

// product list (category and brand embedded)
db.createCollection("products");
db.products.createIndex({ brand: 1 });
db.products.createIndex({ category_top: 1 });

// settings from the dashboard for the producer
db.createCollection("control");
db.control.insertOne({ _id: "producer", rate: 300, paused: false });
