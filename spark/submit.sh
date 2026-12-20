#!/bin/bash
# Runs inside the "spark" container:  docker exec -it shopflow-spark bash /app/submit.sh <Job> [--key value ...]
#   Job = ProductCatalogJob | StreamingJob | SketchEval
JOB=$1; shift
# The streaming job holds the window state; the batch jobs need much less memory.
case "$JOB" in
  StreamingJob|SketchEval) MEM=1536m ;;
  *)                       MEM=768m ;;
esac
exec /opt/spark/bin/spark-submit \
  --master "local[*]" \
  --driver-memory "$MEM" \
  --conf spark.jars.ivy=/root/.ivy2 \
  --driver-java-options "-Dlog4j2.configurationFile=file:/app/log4j2.properties" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0 \
  --class "shopflow.$JOB" \
  /app/target/shopflow.jar "$@"
