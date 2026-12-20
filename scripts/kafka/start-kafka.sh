#!/usr/bin/env bash

set -e

cd "$(dirname "$0")/../.."

export KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"

export KAFKA_HEAP_OPTS="-Xms256m -Xmx512m"

CONFIG="scripts/kafka/ids-server.properties"

mkdir -p runtime/kafka-logs

if [ ! -f runtime/kafka-logs/meta.properties ]; then

    if [ -n "$(ls -A runtime/kafka-logs)" ]; then
        echo "Storage is not empty. Initialization aborted."
        exit 1
    fi

    CLUSTER_ID=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)

    "$KAFKA_HOME/bin/kafka-storage.sh" format \
        -t "$CLUSTER_ID" \
        -c "$CONFIG"
fi

echo "Starting IDS Kafka Broker..."

exec "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONFIG"