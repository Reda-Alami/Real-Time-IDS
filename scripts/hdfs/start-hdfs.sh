#!/usr/bin/env bash

set -e

export HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop}"

export HDFS_NAMENODE_OPTS="-Xms256m -Xmx512m"

export HDFS_DATANODE_OPTS="-Xms128m -Xmx512m"

echo "Starting HDFS NameNode..."

"$HADOOP_HOME/bin/hdfs" --daemon start namenode

echo "Starting HDFS DataNode..."

"$HADOOP_HOME/bin/hdfs" --daemon start datanode

echo "Waiting for HDFS safe mode to finish..."

"$HADOOP_HOME/bin/hdfs" dfsadmin -safemode wait

"$HADOOP_HOME/bin/hdfs" dfsadmin -report

echo "HDFS startup completed."