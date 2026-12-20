
# Event Schema — Real-Time IDS

## 1. Kafka Configuration

Bootstrap servers: localhost:9092

Input topic: network-events
Alert topic: intrusion-alerts

Partitions: 3
Replication factor: 1

Message format: UTF-8 JSON
Message key: event_id
Schema version: 1.0

## 2. Network Event Metadata

| Field | Type | Required |
|---|---|---|
| schema_version | String | Yes |
| event_id | String | Yes |
| flow_id | String | Yes |
| source_ip | String | Yes |
| destination_ip | String | Yes |
| source_port | Integer | Yes |
| destination_port | Integer | Yes |
| protocol | Integer | Yes |
| timestamp_raw | String | Yes |
| published_at | UTC timestamp | Yes |

## 3. Network Features

All selected numerical model input columns
must be included as top-level JSON fields.

Examples:

- flow_duration
- total_fwd_packets
- total_backward_packets
- flow_bytes_per_second
- flow_packets_per_second

The complete feature list is defined by
FeatureConfig.scala and the model manifest.

Numerical features use Double-compatible values.

Missing rate values may be represented as null.

NaN and Infinity must never be emitted as JSON
numeric values.

Ground-truth labels must not be published
to the production inference topic.

## 4. Event Identity

event_id must identify a replayed event uniquely.

The same event_id must be preserved during retries.

flow_id alone is not guaranteed to be unique.

Repeated replay sessions must use distinct
event identities.

## 5. Prediction Schema

| Field | Type |
|---|---|
| schema_version | String |
| event_id | String |
| flow_id | String |
| source_ip | String |
| destination_ip | String |
| source_port | Integer |
| destination_port | Integer |
| protocol | Integer |
| timestamp_raw | String |
| published_at | Timestamp |
| kafka_timestamp | Timestamp |
| processed_at | Timestamp |
| prediction | Double |
| predicted_class | String |
| attack_probability | Double |
| model_name | String |
| model_version | String |
| latency_ms | Long |

## 6. Alert Schema

Alerts use the prediction schema and include:

- alert_id
- intrusion_type

For binary classification:

- 0.0: BENIGN
- 1.0: ATTACK

The exact attack subtype is UNKNOWN unless
a multiclass model explicitly predicts it.

Only ATTACK predictions generate alerts.

## 7. Invalid Events

Invalid JSON, missing required fields and
invalid feature values must be isolated.

Rejected records must include:

- raw_message
- rejection_reason
- rejected_at
- kafka_partition
- kafka_offset

Storage: /ids/rejected

## 8. Time Semantics

timestamp_raw: historical capture timestamp.
published_at: simulated live event publication time.
kafka_timestamp: Kafka record timestamp.
processed_at: inference completion time.

Latency is measured using publication and
processing timestamps on synchronized clocks.

Streaming windows use published_at.

Initial window duration: 10 seconds.
Initial watermark delay: 30 seconds.
Initial processing trigger: 5 seconds.

## 9. HDFS Storage

- /ids/events
- /ids/predictions
- /ids/alerts
- /ids/rejected
- /ids/aggregations
- /ids/checkpoints/detection
- /ids/checkpoints/monitoring

Each independent streaming query must use
its own durable checkpoint directory.
