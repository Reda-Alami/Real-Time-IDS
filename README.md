
# Real-Time Intrusion Detection System (IDS)

A distributed Big Data and Machine Learning platform for real-time network intrusion detection using Apache Spark, Kafka, MLlib and Hadoop HDFS.

## Academic Context

- University: Université Euromed de Fès (UEMF)
- Module: Mega Data II
- Academic year: 2026–2027

### Team

- Reda El Alami Idrissi
- Othmane Baddir

## Project Objectives

- Process and clean the CICIDS2017 dataset.
- Train and compare intrusion detection models.
- Simulate real-time network traffic using Apache Kafka.
- Perform online classification with Spark Structured Streaming.
- Generate intrusion alerts.
- Persist events and predictions in HDFS.
- Monitor security indicators and streaming performance.

## Technology Stack

| Technology | Version |
|---|---|
| Java | 11 |
| Scala | 2.12.18 |
| sbt | 1.13.0 |
| Apache Spark | 3.5.0 |
| Spark MLlib | 3.5.0 |
| Spark Structured Streaming | 3.5.0 |
| Apache Kafka | 3.5.0 |
| Hadoop HDFS | 3.3.6 |
| Python | Dataset auditing |
| Git / GitHub | Version control |

## Architecture

```mermaid
flowchart TD
    A[CICIDS2017 Dataset] --> B[Data Preparation]
    B --> C[Train / Validation / Test]
    C --> D[MLlib Training and Evaluation]
    D --> E[Best PipelineModel]
    C --> F[Dataset Replay]
    F --> G[Kafka Producer]
    G --> H[network-events]
    H --> I[Spark Structured Streaming]
    E --> I
    I --> J[Network Predictions]
    I --> K[Rejected Events]
    J --> L[HDFS]
    K --> L
    J --> M[Intrusion Alerts]
    M --> N[intrusion-alerts]
    M --> L
    L --> O[Security Analytics]
    I --> P[Performance Monitoring]
```

## Dataset

CICIDS2017 — TrafficLabelling version.

Official source:
https://www.unb.ca/cic/datasets/ids-2017.html

### Preliminary Dataset Audit

| Indicator | Value |
|---|---:|
| CSV files | 8 |
| Raw observations | 3,119,345 |
| Raw columns | 85 |
| Unique source columns | 84 |
| Missing labels | 288,602 |
| Labelled observations | 2,830,743 |
| BENIGN observations | 2,273,097 |
| ATTACK observations | 557,646 |
| Valid original classes | 15 |
| Numerical candidates | 79 |
| Baseline flow features | 76 |
| NaN cells | 1,358 |
| Infinite cells | 4,376 |

These figures are preliminary and precede final cleaning,
deduplication and dataset splitting.

## Machine Learning Models

- Logistic Regression
- Random Forest
- Decision Tree
- Gradient Boosted Trees (optional)

### Evaluation Metrics

- Accuracy
- Precision
- Recall
- F1-Score
- Macro F1
- ROC-AUC
- PR-AUC
- False Positive Rate
- Confusion Matrix
- Training and inference time

The primary model selection metric is Attack F1-Score.

## Project Structure

```text
Real-Time-IDS/
├── data/
│   ├── raw/
│   ├── processed/
│   └── replay/
├── src/
│   ├── main/scala/ids/
│   │   ├── config/
│   │   ├── common/
│   │   ├── data/
│   │   ├── features/
│   │   ├── ml/
│   │   ├── producer/
│   │   ├── streaming/
│   │   ├── storage/
│   │   └── monitoring/
│   └── test/scala/ids/
├── scripts/
│   ├── kafka/
│   ├── hdfs/
│   └── run/
├── models/
├── results/
├── dashboard/
├── visualization/
├── docs/
│   ├── architecture/
│   ├── figures/
│   ├── screenshots/
│   └── report/
├── build.sbt
└── README.md
```

## Task Allocation

| Job | Responsibility | Owner |
|---|---|---|
| Job 1 | Data Preparation and Feature Engineering | Reda |
| Job 2 | Logistic Regression and Random Forest | Reda |
| Job 2 | Decision Tree, optional GBT and Model Selection | Othmane |
| Job 3 | Kafka Producer and Dataset Replay | Othmane |
| Job 4 | Streaming Classification | Reda |
| Job 5 | Alerts and HDFS Persistence | Othmane |
| Job 6 | Streaming Performance and Benchmarks | Reda |
| Job 6 | Security Analytics and Aggregations | Othmane |

## Installation

### Prerequisites

- Java 11
- sbt
- Apache Kafka 3.5.0
- Hadoop HDFS 3.3.6
- Python 3

Hadoop must be configured and initialized before
running the HDFS startup scripts.

### Clone the Repository

```bash
git clone https://github.com/Reda-Alami/Real-Time-IDS.git
cd Real-Time-IDS
```

### Environment Variables

```bash
export KAFKA_HOME="$HOME/kafka"
export HADOOP_HOME="$HOME/hadoop"
export IDS_RAW_DATA_PATH="/path/to/TrafficLabelling"
export IDS_KAFKA_SERVERS="localhost:9092"
export IDS_HDFS_BASE_PATH="hdfs://localhost:9000/ids"
```

### Compile

```bash
sbt compile
```

### Start Kafka

In a dedicated terminal:

```bash
bash scripts/kafka/start-kafka.sh
```

In a second terminal:

```bash
bash scripts/kafka/create-topics.sh
```

### Start HDFS

```bash
bash scripts/hdfs/start-hdfs.sh
bash scripts/hdfs/init-hdfs.sh
```

### Check Infrastructure

```bash
bash scripts/run/check-services.sh
```

## Dataset Auditing

```bash
python3 scripts/inspect_dataset.py
python3 scripts/audit_dataset_quality.py
```

## Infrastructure Tests

```bash
sbt "Test / runMain ids.EnvironmentTest"
sbt "Test / runMain ids.FeatureSchemaTest"
sbt "Test / runMain ids.SchemaContractTest"
sbt "Test / runMain ids.ModelContractTest"
```

### End-to-End Integration Test

Kafka and HDFS must be running.

```bash
"$KAFKA_HOME/bin/kafka-topics.sh" \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic ids-smoke-test \
  --partitions 1 \
  --replication-factor 1

sbt "Test / runMain ids.IntegrationTest"
```

### Validated Integration Results

- Kafka event publication: successful
- Spark Structured Streaming consumption: successful
- MLlib inference: successful
- HDFS Parquet persistence: successful
- Streaming checkpoint creation: successful
- Synthetic events processed: 4/4
- Expected synthetic classifications: 4/4

These results validate infrastructure integration,
not predictive performance on CICIDS2017.

## Integration Contracts

- [Data Contract](docs/architecture/DATA_CONTRACT.md)
- [Event Schema](docs/architecture/EVENT_SCHEMA.md)
- [Model Contract](docs/architecture/MODEL_CONTRACT.md)
- [Task Allocation](docs/architecture/TASK_ALLOCATION.md)

## Development Status

- [x] Project architecture
- [x] Infrastructure configuration
- [x] Environment validation
- [x] End-to-end integration test
- [x] Preliminary dataset audit
- [x] Shared integration contracts
- [x] Shared Scala schemas and interfaces
- [x] Infrastructure startup scripts created
- [ ] Job 1 — Data Preparation
- [ ] Job 2 — Machine Learning
- [ ] Job 3 — Kafka Producer
- [ ] Job 4 — Streaming Classification
- [ ] Job 5 — Alerts and Persistence
- [ ] Job 6 — Monitoring and Analytics
- [ ] Final Report and Presentation

## Git Workflow

- `main`
- `feature/reda-data-ml-streaming`
- `feature/othmane-ml-kafka-analytics`
- `integration/ids-platform`

Development is organized through individual feature
branches, pull requests and integration reviews.

Raw datasets, trained model binaries and runtime
storage are excluded from Git.
