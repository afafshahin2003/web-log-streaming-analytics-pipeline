#!/bin/bash

source ~/.bashrc

echo "Stopping Flume Agent 1..."

pkill -TERM -f 'org.apache.flume.node.Application.*agent1' || true

sleep 5

echo "Stopping Spark..."

pkill -TERM -f 'org.apache.spark.deploy.SparkSubmit.*spark_influxdb_pipeline.py' || true

echo "Stopping Flume Agent 2..."

pkill -TERM -f 'org.apache.flume.node.Application.*agent2' || true

sleep 10

echo "Stopping Kafka UI..."

pkill -TERM -f 'kafka-ui-api-v0.7.2.jar' || true

echo "Stopping Kafka..."

kafka-server-stop.sh

sleep 10

echo "Stopping Hadoop..."

hdfs --daemon stop datanode
hdfs --daemon stop namenode

echo "Stopping Grafana and InfluxDB..."

sudo systemctl stop grafana-server
sudo systemctl stop influxdb

echo "Shutdown commands completed."

