#!/usr/bin/env bash

set -e

export HADOOP_HOME="${HADOOP_HOME:-$HOME/hadoop}"

BASE="${IDS_HDFS_BASE_PATH:-hdfs://localhost:9000/ids}"

for DIRECTORY in \
    events \
    predictions \
    alerts \
    rejected \
    aggregations \
    checkpoints/detection \
    checkpoints/monitoring
do

    "$HADOOP_HOME/bin/hdfs" dfs \
        -mkdir -p "$BASE/$DIRECTORY"

done

echo "IDS HDFS directories:"

"$HADOOP_HOME/bin/hdfs" dfs -ls -R "$BASE"