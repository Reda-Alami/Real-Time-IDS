#!/usr/bin/env bash

set -e

export KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"

BROKER="${IDS_KAFKA_SERVERS:-localhost:9092}"

for TOPIC in network-events intrusion-alerts
do

    "$KAFKA_HOME/bin/kafka-topics.sh" \
        --bootstrap-server "$BROKER" \
        --create \
        --if-not-exists \
        --topic "$TOPIC" \
        --partitions 3 \
        --replication-factor 1

done

echo "IDS Kafka topics:"

"$KAFKA_HOME/bin/kafka-topics.sh" \
    --bootstrap-server "$BROKER" \
    --describe