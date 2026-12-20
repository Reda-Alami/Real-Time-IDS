#!/usr/bin/env bash

export KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"

export HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop}"

BROKER="${IDS_KAFKA_SERVERS:-localhost:9092}"

HDFS_BASE="${IDS_HDFS_BASE_PATH:-hdfs://localhost:9000/ids}"

echo "===================================="
echo "IDS INFRASTRUCTURE STATUS"
echo "===================================="

echo ""
echo "1. JAVA PROCESSES"

jps

echo ""
echo "2. KAFKA STATUS"

if "$KAFKA_HOME/bin/kafka-topics.sh" \
    --bootstrap-server "$BROKER" \
    --list
then
    echo "Kafka: AVAILABLE"
else
    echo "Kafka: UNAVAILABLE"
fi

echo ""
echo "3. HDFS STATUS"

if "$HADOOP_HOME/bin/hdfs" dfs -ls "$HDFS_BASE"
then
    echo "HDFS IDS directory: AVAILABLE"
else
    echo "HDFS IDS directory: UNAVAILABLE"
fi

echo ""
echo "4. DISK SPACE"

df -h .