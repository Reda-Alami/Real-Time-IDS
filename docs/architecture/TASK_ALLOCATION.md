
# Task Allocation — Real-Time IDS

## Team

- Reda El Alami Idrissi
- Othmane Baddir

## Job 1 — Data Preparation

Owner: Reda

- Dataset ingestion
- Exploratory Data Analysis
- Data cleaning
- Data quality validation
- Label normalization
- Duplicate detection
- Feature engineering
- Train, validation and test splitting
- Parquet persistence

## Job 2 — Machine Learning

Reda:

- Logistic Regression
- Random Forest
- Class imbalance experiments
- Hyperparameter tuning
- Individual model evaluation

Othmane:

- Decision Tree
- Gradient Boosted Trees (optional)
- Hyperparameter tuning
- Individual model evaluation
- Model comparison
- Best model selection
- Model and pipeline persistence
- Training orchestration

Shared:

- Evaluation protocol
- Feature contract
- Model compatibility tests

## Job 3 — Kafka Data Producer

Owner: Othmane

- Kafka Producer
- Dataset replay
- JSON serialization
- Publication rate configuration
- Event identification
- Publication timestamps
- Kafka topic management

## Job 4 — Streaming Classification

Owner: Reda

- Kafka Consumer
- Spark Structured Streaming
- JSON parsing
- Event schema validation
- Invalid event detection
- Saved model loading
- Streaming inference
- IntrusionDetectionApp orchestration

## Job 5 — Alerts and HDFS

Owner: Othmane

- Kafka alert publishing
- HDFS event persistence
- HDFS prediction persistence
- HDFS alert persistence
- Rejected event storage
- Checkpoint coordination
- Date-based storage organization

## Job 6 — Monitoring and Analytics

Reda:

- Streaming metrics
- Micro-batch execution time
- Throughput measurement
- End-to-end latency
- Trigger interval experiments
- Partition parallelism experiments

Othmane:

- Temporal aggregations
- Suspicious events per 10-second window
- Alerts over time
- Predicted class distribution
- Suspicious events by source IP
- Normal versus suspicious traffic
- Total processed events
- Intrusion category distribution
- Optional monitoring dashboard

## Shared Responsibilities

- Integration contracts
- Common configuration
- Schema compatibility
- End-to-end integration tests
- Checkpoint recovery tests
- Documentation
- Scientific report
- Final presentation
- Live demonstration

## Git Workflow

Main branch:

main

Reda:

feature/reda-data-ml-streaming

Othmane:

feature/othmane-ml-kafka-analytics

Integration:

integration/ids-platform

Use pull requests and code reviews.

Preserve individual commit history.
Avoid overlapping ownership of implementation files.
Do not commit raw datasets or trained model binaries.
