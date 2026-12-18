#!/bin/bash

set -e

source ~/.bashrc

BASE="$HOME/web-log-pipeline"

echo "Starting Hadoop..."

hdfs --daemon start namenode
hdfs --daemon start datanode

echo "Starting Kafka..."

if ! pgrep -f 'kafka.Kafka' > /dev/null; then
    kafka-server-start.sh -daemon \
    /opt/kafka/config/kraft/server.properties
fi

sleep 10

echo "Starting InfluxDB and Grafana..."

sudo systemctl start influxdb
sudo systemctl start grafana-server

echo "Starting Kafka UI..."

if ! pgrep -f 'kafka-ui-api-v0.7.2.jar' > /dev/null; then
    nohup java -Xms128m -Xmx512m \
    -jar /opt/kafka-ui/kafka-ui-api-v0.7.2.jar \
    --spring.config.additional-location=file:/opt/kafka-ui/application.yml \
    > "$BASE/logs/kafka-ui.log" 2>&1 < /dev/null &
fi

echo "Starting Flume Agent 1..."

if ! pgrep -f 'org.apache.flume.node.Application.*agent1' > /dev/null; then
    nohup flume-ng agent \
    --conf /opt/flume/conf \
    --conf-file "$BASE/config/flume-to-kafka.conf" \
    --name agent1 \
    -Dflume.root.logger=INFO,console \
    -Dflume.monitoring.type=http \
    -Dflume.monitoring.port=41414 \
    >> "$BASE/logs/flume-agent1.log" 2>&1 < /dev/null &
fi

echo "Starting Flume Agent 2..."

if ! pgrep -f 'org.apache.flume.node.Application.*agent2' > /dev/null; then
    nohup flume-ng agent \
    --conf /opt/flume/conf \
    --conf-file "$BASE/config/flume-to-hdfs.conf" \
    --name agent2 \
    -Dflume.root.logger=INFO,console \
    -Dflume.monitoring.type=http \
    -Dflume.monitoring.port=41415 \
    >> "$BASE/logs/flume-agent2.log" 2>&1 < /dev/null &
fi

echo "Starting Spark Streaming..."

source "$BASE/config/influxdb.env"

if ! pgrep -f 'org.apache.spark.deploy.SparkSubmit.*spark_influxdb_pipeline.py' > /dev/null; then
    TZ=UTC nohup spark-submit \
    --master local[2] \
    --driver-memory 2g \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 \
    "$BASE/scripts/spark_influxdb_pipeline.py" \
    >> "$BASE/logs/spark-streaming.log" 2>&1 < /dev/null &
fi

echo "Startup commands completed."
echo "Check service readiness before replaying logs."
