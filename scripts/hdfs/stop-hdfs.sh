#!/usr/bin/env bash

export HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop}"

echo "Stopping HDFS DataNode..."

"$HADOOP_HOME/bin/hdfs" --daemon stop datanode

echo "Stopping HDFS NameNode..."

"$HADOOP_HOME/bin/hdfs" --daemon stop namenode

jps