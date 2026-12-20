#!/bin/bash
# Runs a Spark job inside the container, e.g.:
# docker exec -it shopflow-spark bash /app/submit.sh StreamingJob
JOB=$1; shift
# the streaming job needs more memory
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
