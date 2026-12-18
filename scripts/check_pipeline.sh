#!/bin/bash

echo "========== JAVA PROCESSES =========="
jps

echo "========== SYSTEM SERVICES =========="
systemctl is-active influxdb
systemctl is-active grafana-server

echo "========== NETWORK SERVICES =========="

for port in 9000 9870 9092 8080 41414 41415 4040 8086 3000
do
    if ss -lnt | grep -qE ":${port}[[:space:]]"; then
        echo "Port $port : LISTENING"
    else
        echo "Port $port : NOT LISTENING"
    fi
done

echo "========== MEMORY =========="
free -h

echo "========== DISK =========="
df -h /

echo "========== HDFS =========="
hdfs dfsadmin -report
