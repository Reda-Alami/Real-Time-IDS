
# Real-Time Intrusion Detection System (IDS)

![Scala](https://img.shields.io/badge/Scala-2.12.18-red)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.0-orange)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.5.0-black)
![Java](https://img.shields.io/badge/Java-11-blue)
![HDFS](https://img.shields.io/badge/Hadoop-HDFS-yellow)
![Status](https://img.shields.io/badge/Status-Integrated-success)

A distributed Big Data and Machine Learning platform for near-real-time network intrusion detection using Apache Spark, GraphX, MLlib, Apache Kafka, Spark Structured Streaming and Hadoop HDFS.

The system replays historical network flows, classifies incoming events, generates intrusion alerts, persists results and provides an interactive security monitoring dashboard.

---

## Academic Context

| Information | Details |
|---|---|
| University | Université Euromed de Fès (UEMF) |
| Program | Big Data Engineering |
| Module | Mega Data II |
| Academic Year | 2026–2027 |

### Authors

- Reda El Alami Idrissi
- Othmane Baddir

---

## Table of Contents

- [Project Objectives](#project-objectives)
- [Technology Stack](#technology-stack)
- [System Architecture](#system-architecture)
- [Dataset](#dataset)
- [Machine Learning](#machine-learning)
- [Real-Time Streaming Pipeline](#real-time-streaming-pipeline)
- [Monitoring Dashboard](#monitoring-dashboard)
- [Performance Benchmarks](#performance-benchmarks)
- [Distributed Integration](#distributed-integration)
- [Project Structure](#project-structure)
- [Installation and Execution](#installation-and-execution)
- [Testing and Validation](#testing-and-validation)
- [Team Contributions](#team-contributions)
- [Limitations and Future Work](#limitations-and-future-work)

---

## Project Objectives

- Process and clean a large-scale cybersecurity dataset.
- Detect duplicate and related network flows using Spark GraphX.
- Reduce data leakage between training, validation and test datasets.
- Train, optimize and compare four Spark MLlib classification models.
- Automatically select a model according to its Attack F1-score.
- Simulate incoming network traffic through Apache Kafka.
- Perform online intrusion detection with Spark Structured Streaming.
- Generate, publish and persist security alerts.
- Ensure recovery through independent streaming checkpoints.
- Monitor throughput, latency and Kafka backlog.
- Evaluate local and distributed execution.

---

## Technology Stack

| Technology | Version / Role |
|---|---|
| Java | 11 |
| Scala | 2.12.18 |
| sbt | 1.13.0 |
| Apache Spark | 3.5.0 |
| Spark SQL | Data preparation and analytics |
| Spark GraphX | Network flow relationship analysis |
| Spark MLlib | Machine Learning |
| Spark Structured Streaming | Stream processing |
| Apache Kafka | 3.5.0 |
| Hadoop HDFS | 3.3.6 |
| Apache Parquet | Persistent columnar storage |
| Python 3 | Data auditing and monitoring dashboard |
| JSON | Event serialization and monitoring metrics |
| Git / GitHub | Collaborative development |

---

## System Architecture

```mermaid
flowchart TD
    subgraph Offline["Offline Data and Machine Learning Pipeline"]
        A[CICIDS2017 Dataset] --> B[Spark SQL Cleaning and EDA]
        B --> C[GraphX Connected Components]
        C --> D[Leakage-Aware Dataset Split]
        D --> E[Training Dataset]
        D --> F[Validation Dataset]
        D --> G[Test Dataset]

        E --> H[MLlib Model Training]
        H --> I[Hyperparameter Tuning]
        F --> I
        I --> J[Threshold Optimization]
        J --> K[Model Comparison]
        K --> L[Selected Decision Tree Pipeline]
    end

    subgraph Online["Online Streaming Pipeline"]
        F --> M[Kafka Producer]
        M --> N[network-events]
        N --> O[Spark Structured Streaming]
        O --> P[JSON Parsing and Validation]
        P --> Q[Valid Events]
        P --> R[Rejected Events]
        Q --> S[MLlib Streaming Inference]
        L --> S
        S --> T[Predictions]
        T --> U[Intrusion Alerts]
        U --> V[intrusion-alerts]
    end

    Q --> W[HDFS Parquet Storage]
    R --> W
    T --> W
    U --> W
    T --> X[Windowed Security Aggregations]
    X --> W
    S --> Y[Performance Monitoring]
    W --> Z[Interactive Dashboard]
    Y --> Z
```

The architecture separates offline model development from online inference.

Raw ground-truth labels are excluded from Kafka events and streaming predictions.

---

## Dataset

The project uses the **CICIDS2017 — TrafficLabelling dataset**, published by the Canadian Institute for Cybersecurity.

Official source:

https://www.unb.ca/cic/datasets/ids-2017.html

### Initial Dataset Audit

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
| Original classes | 15 |
| Baseline flow features | 76 |
| NaN cells | 1,358 |
| Infinite cells | 4,376 |

These figures represent the preliminary dataset audit before final cleaning and splitting.

### Data Preparation

The preprocessing workflow includes:

1. Dataset loading with Spark SQL.
2. Schema normalization and type conversion.
3. Missing-value analysis.
4. NaN and infinite-value detection.
5. Binary label construction.
6. Duplicate and related-flow analysis.
7. Feature preparation.
8. Leakage-aware partitioning.
9. Parquet export.
10. Dataset integrity verification.

Binary classification labels:

- `0.0`: BENIGN
- `1.0`: ATTACK

### GraphX and Data Leakage Prevention

Spark GraphX is used to represent relationships between network flows.

Connected Components identify groups of related observations.

These groups are considered during dataset splitting to reduce the risk of related network flows appearing in different partitions.

The objective is to obtain a more reliable evaluation of model generalization.

### Final Dataset Partitions

| Partition | Records | Purpose |
|---|---:|---|
| Train | 2,042,185 | Model training |
| Validation | 393,150 | Tuning, threshold optimization and model selection |
| Test | 395,205 | Independent final evaluation |
| Total | 2,830,540 | Prepared dataset |

Data partitions are shared between team members to ensure consistent model comparisons.

The validation partition is also used for controlled network traffic replay during streaming experiments.

---

## Machine Learning

Four supervised binary classification models were developed using Spark MLlib:

- Logistic Regression
- Random Forest
- Decision Tree
- Gradient Boosted Trees

### Training Methodology

The model development workflow includes:

- Feature preprocessing.
- Missing-value imputation.
- Feature vector assembly.
- Weighted and unweighted model experiments.
- Hyperparameter tuning.
- Decision threshold optimization.
- Validation-based model selection.
- PipelineModel persistence.
- Model manifest generation.
- Label-free inference verification.

The finalized models use 68 input features.

### Model Evaluation Metrics

Models are evaluated using:

- Accuracy
- Attack Precision
- Attack Recall
- Attack F1-score
- Macro F1-score
- Weighted F1-score
- False Positive Rate
- False Negative Rate
- ROC-AUC
- PR-AUC
- Confusion matrix
- Training time
- Inference time

Attack F1-score is the primary model selection criterion.

### Model Comparison

Results obtained on the common validation dataset:

| Rank | Model | Accuracy | Precision | Recall | Attack F1 | FPR |
|---:|---|---:|---:|---:|---:|---:|
| 1 | Decision Tree | 99.8565% | 99.5435% | 99.7328% | **99.6381%** | 0.1129% |
| 2 | Random Forest | 99.7718% | 99.1165% | 99.7366% | 99.4256% | 0.2195% |
| 3 | Gradient Boosted Trees | 99.6571% | 99.1885% | 99.0789% | 99.1336% | 0.2001% |
| 4 | Logistic Regression | 94.5410% | 86.5160% | 85.8002% | 86.1566% | 3.3012% |

**Selected model: Decision Tree**

The Decision Tree achieved the highest Attack F1-score and the lowest False Positive Rate among the four selected candidates.

### Final Decision Tree Configuration

| Parameter | Value |
|---|---|
| Algorithm | Decision Tree |
| Maximum depth | 15 |
| Maximum bins | 64 |
| Minimum instances per node | 5 |
| Impurity criterion | Entropy |
| Class weighting | Disabled |
| Decision threshold | 0.5 |
| Input features | 68 |
| Validation Attack F1 | 99.6381% |
| Validation ROC-AUC | 0.9998 |
| Validation PR-AUC | 0.9992 |

The selected deployment pipeline is available in:

```text
models/best_pipeline/
```

Detailed validation comparison:

[Model comparison results](results/evaluation/model_comparison/validation.csv)

Validation metrics must not be confused with independent test-set performance.

---

## Real-Time Streaming Pipeline

### Kafka Producer

The producer replays network flows from the validation dataset.

Main features:

- Configurable publication rate.
- Configurable number of network events.
- Reproducible event identifiers.
- JSON serialization.
- UTC publication timestamps.
- Kafka acknowledgement verification.
- Event schema validation.
- Exclusion of ground-truth labels.

Kafka topic configuration:

| Topic | Purpose |
|---|---|
| network-events | Incoming network flow events |
| intrusion-alerts | Detected security alerts |

### Spark Structured Streaming Consumer

The streaming pipeline performs:

```text
Kafka Event Source
        |
        v
JSON Event Parser
        |
        v
Event Validator
        |
        +------------------> Rejected Events
        |
        v
Streaming Model Loader
        |
        v
MLlib Streaming Inference
        |
        v
BENIGN / ATTACK Predictions
        |
        +------------------> Intrusion Alerts
        |
        v
HDFS Parquet Storage
```

The inference component loads the trained MLlib PipelineModel and its associated manifest.

The prediction threshold is obtained from the model configuration rather than hardcoded into the inference logic.

### Streaming Configuration

| Parameter | Default Value |
|---|---|
| Kafka partitions | 3 |
| Kafka replication factor | 1 |
| Processing trigger | 5 seconds |
| Aggregation window | 10 seconds |
| Watermark delay | 30 seconds |
| Maximum offsets per trigger | 5,000 |
| Spark master | local[2] |
| Output format | Parquet |
| Compression | Snappy |

### Fault Tolerance

Independent checkpoint directories support streaming recovery.

Recovery tests were performed during development to verify:

- Kafka offset recovery.
- Streaming query restart.
- Event conservation.
- Duplicate detection.
- HDFS persistence continuity.

---

## Monitoring Dashboard

The interactive dashboard provides four main sections.

### Overview

- Total analyzed network flows.
- Predicted benign flows.
- Predicted attacks.
- Peak traffic per window.
- Network traffic evolution.

### Alerts

- Intrusion alert history.
- Source and destination IP addresses.
- Source and destination ports.
- Network protocol.
- Attack probability.
- Detection latency.
- Model traceability.

### Performance

- Input throughput.
- Processing throughput.
- Micro-batch duration.
- Kafka backlog.
- P50 latency.
- P95 latency.
- P99 latency.
- Streaming application status.

### Models

- Model comparison.
- Selected model.
- Classification metrics.
- Model metadata.

The dashboard reads local monitoring files and mirrored streaming outputs.

The underlying persistent data is stored in HDFS.

During execution, monitoring files are generated in:

```text
runtime/ids-live/<run_id>/
```

Examples:

```text
metrics.json
progress.json
heartbeat
raw_progress/
predictions-*.jsonl
alerts-*.jsonl
```

Dashboard screenshots are available in:

[Project screenshots](docs/screenshots/)

---

## Performance Benchmarks

Controlled experiments were conducted to evaluate the effect of Spark processing trigger intervals.

### Experimental Environment

- Local Apache Spark execution.
- Decision Tree deployment model.
- CICIDS2017 validation replay.
- Three Kafka partitions.
- HDFS persistence.
- Interactive dashboard enabled.
- 600 events per experiment.
- Target publication rate of 10 events per second.

### Experimental Results

| Metric | E1 | E2 | E3 |
|---|---:|---:|---:|
| Trigger interval | 2 s | 5 s | 10 s |
| Published events | 600 | 600 | 600 |
| Spark input records | 600 | 600 | 600 |
| Producer rate (events/s) | 10.01 | 10.01 | 10.01 |
| Non-empty micro-batches | 3 | 4 | 3 |
| Average batch duration (ms) | 50,224 | 24,249 | 30,230 |
| Maximum batch duration (ms) | 59,053 | 39,480 | 40,975 |
| Processing rate during batches (events/s) | 3.98 | 6.19 | 6.62 |
| P50 latency (ms) | 27,321 | 9,163 | 16,398 |
| P95 latency (ms) | 55,975 | 25,832 | 37,899 |
| P99 latency (ms) | 58,374 | 28,231 | 40,298 |
| Final observed Kafka backlog | 0 | 0 | 0 |

### Interpretation

The five-second trigger provided the lowest observed prediction latencies.

Compared with the two-second trigger, it reduced:

- P50 latency by approximately 66.5%.
- P95 latency by approximately 53.8%.
- P99 latency by approximately 51.6%.

The ten-second trigger achieved the highest processing rate during active micro-batches but resulted in higher prediction latencies than the five-second configuration.

These observations support the use of a five-second default trigger in the tested environment.

Results are specific to the experimental hardware and workload. Each configuration represents one measured run.

Kafka backlog measurements are observations at sampled micro-batch boundaries, not a continuous measurement of queue size.

---

## Distributed Integration

The system was also validated using two physical machines connected to the same network.

```mermaid
flowchart LR
    subgraph O["Othmane's Machine"]
        A[Dataset Replay] --> B[Kafka Producer]
    end

    subgraph R["Reda's Machine"]
        C[Kafka Broker]
        D[Spark Consumer]
        E[Decision Tree Model]
        F[HDFS Storage]
        G[Monitoring Dashboard]

        C --> D
        E --> D
        D --> F
        D --> G
    end

    B -->|Local Network| C
```

### Distributed Producer/Consumer Validation

| Indicator | Result |
|---|---:|
| Published events | 10 |
| Kafka acknowledgements | 10 |
| Generated predictions | 10 |
| Unique predictions | 10 |
| Predicted BENIGN events | 8 |
| Predicted ATTACK events | 2 |
| Rejected events | 0 |
| Observed lost events | 0 |
| Duplicate predictions | 0 |

### Extended Local Integration

An additional integrated pipeline validation was performed on 600 events:

| Indicator | Result |
|---|---:|
| Published and processed events | 600 |
| Predicted BENIGN flows | 522 |
| Predicted ATTACK flows | 78 |
| Generated alerts | 78 |
| Rejected events | 0 |
| Observed lost events | 0 |
| Observed duplicate events | 0 |

These experiments validate streaming integration and event conservation. They do not independently measure classification accuracy because the replayed streaming messages exclude ground-truth labels.

---

## Project Structure

```text
Real-Time-IDS/
│
├── data/
│   ├── raw/
│   ├── processed/
│   └── replay/
│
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
│   │   ├── alerts/
│   │   ├── analytics/
│   │   └── monitoring/
│   └── test/scala/ids/
│
├── ids-live/
│   ├── LiveIDS.scala
│   ├── run.sh
│   └── dashboard/
│
├── models/
│   ├── feature_preprocessing/
│   ├── logistic_regression/
│   ├── random_forest/
│   ├── decision_tree/
│   ├── gradient_boosted_trees/
│   └── best_pipeline/
│
├── results/
│   ├── eda/
│   ├── quality/
│   ├── evaluation/
│   └── benchmarks/
│
├── scripts/
│   ├── kafka/
│   ├── hdfs/
│   └── run/
│
├── docs/
│   ├── architecture/
│   ├── figures/
│   ├── screenshots/
│   └── report/
│
├── project/
├── build.sbt
├── .gitignore
└── README.md
```

Raw datasets and runtime files are excluded from Git.

The finalized ML pipelines and selected experimental artifacts are versioned to improve reproducibility.

---

## Installation and Execution

### Prerequisites

- Java 11
- sbt 1.13.0
- Apache Kafka 3.5.0
- Hadoop HDFS 3.3.6
- Python 3
- Git

Hadoop must be installed, configured and initialized before starting the infrastructure.

### 1. Clone the Repository

```bash
git clone https://github.com/Reda-Alami/Real-Time-IDS.git

cd Real-Time-IDS
```

### 2. Configure Environment Variables

Adapt installation paths to your local environment.

```bash
export KAFKA_HOME="$HOME/kafka"

export HADOOP_HOME="$HOME/hadoop"

export IDS_RAW_DATA_PATH="/path/to/TrafficLabelling"

export IDS_KAFKA_SERVERS="localhost:9092"

export IDS_HDFS_BASE_PATH="hdfs://localhost:9000/ids"
```

The raw CICIDS2017 dataset must be downloaded separately.

To run network traffic replay, the prepared validation Parquet dataset must be available at:

```text
data/processed/validation/
```

The finalized model artifacts are included in the repository, so model retraining is not required for inference.

### 3. Compile the Project

```bash
sbt compile
```

### 4. Start Kafka

In a dedicated terminal:

```bash
bash scripts/kafka/start-kafka.sh
```

Create the required topics:

```bash
bash scripts/kafka/create-topics.sh
```

### 5. Start HDFS

```bash
bash scripts/hdfs/start-hdfs.sh

bash scripts/hdfs/init-hdfs.sh
```

Check infrastructure availability:

```bash
bash scripts/run/check-services.sh
```

### 6. Start the Streaming Application

In Terminal 1:

```bash
IDS_KAFKA_SERVERS=localhost:9092 \
IDS_TRIGGER_SECONDS=5 \
bash ids-live/run.sh demo01
```

Wait for:

```text
IDS LIVE READY
```

Use a new run identifier for every independent experiment.

### 7. Launch the Dashboard

In Terminal 2:

```bash
python3 ids-live/dashboard/live.py demo01
```

Open:

http://127.0.0.1:8767

### 8. Start the Producer

In Terminal 3:

```bash
IDS_KAFKA_SERVERS=localhost:9092 \
sbt "runMain ids.producer.NetworkEventProducer --send 600 10 demo01"
```

Arguments:

| Argument | Meaning |
|---|---|
| 600 | Number of events |
| 10 | Target events per second |
| demo01 | Experiment identifier |

The dashboard updates as predictions and alerts become available.

The producer also provides a preflight mode without Kafka publication:

```bash
sbt "runMain ids.producer.NetworkEventProducer --dry-run 10"
```

### 9. Inspect HDFS Results

```bash
hdfs dfs -ls /ids/live/demo01/
```

```bash
hdfs dfs -ls /ids/live/demo01/predictions

hdfs dfs -ls /ids/live/demo01/alerts
```

### 10. Inspect Streaming Metrics

```bash
cat runtime/ids-live/demo01/metrics.json
```

### 11. Stop the Application

Stop the Producer, dashboard and Consumer using `Ctrl+C`.

Then stop the infrastructure when it is no longer required:

```bash
bash scripts/hdfs/stop-hdfs.sh
```

For distributed execution, configure a reachable Kafka advertised listener on the broker and set `IDS_KAFKA_SERVERS` on the remote producer accordingly.

---

## Testing and Validation

The project includes automated and integration tests covering:

- Shared schema contracts.
- Model manifest validation.
- Kafka event source.
- JSON parsing.
- Event validation.
- Label-free inference.
- Batch and streaming prediction consistency.
- HDFS persistence.
- Streaming checkpoint recovery.
- Dashboard metric serialization.
- Kafka backlog computation.
- Latency percentile calculation.
- Micro-batch progress persistence.
- Python dashboard functionality.

### Scala Compilation and Test Compilation

```bash
sbt compile "Test / compile"
```

### Python Dashboard Tests

```bash
python3 -m unittest discover \
  -s ids-live/dashboard \
  -p "test_*.py"
```

Integration and recovery tests were successfully performed during development.

Scala source and test compilation also succeeded following the branch merge.

The final dashboard adaptations were integrated afterward. A new full end-to-end execution of that final revision was not performed.

---

## Integration Contracts

- [Data Contract](docs/architecture/DATA_CONTRACT.md)
- [Event Schema](docs/architecture/EVENT_SCHEMA.md)
- [Model Contract](docs/architecture/MODEL_CONTRACT.md)
- [Task Allocation](docs/architecture/TASK_ALLOCATION.md)

---

## Team Contributions

### Reda El Alami Idrissi

- Dataset auditing and exploratory data analysis.
- Data cleaning and feature engineering.
- GraphX relationship analysis.
- Leakage-aware dataset partitioning.
- Logistic Regression development.
- Random Forest training and optimization.
- Decision threshold optimization.
- Streaming model loading.
- Kafka event consumption.
- JSON parsing and event validation.
- Streaming ML inference.
- Prediction and rejected-event persistence.
- Checkpoint recovery validation.
- Streaming performance monitoring.
- Latency and Kafka backlog measurement.
- Experimental benchmarks.

### Othmane Baddir

- Decision Tree development and optimization.
- Gradient Boosted Trees development.
- Model comparison and selection.
- Kafka Producer implementation.
- Dataset replay.
- Intrusion alert management.
- Kafka alert publication.
- Event and alert persistence.
- Windowed security aggregations.
- Watermark-based stream processing.
- Interactive monitoring dashboard.

### Shared Contributions

- System architecture and integration contracts.
- Distributed Kafka testing.
- End-to-end pipeline integration.
- Model evaluation methodology.
- GitHub integration.
- Technical documentation.
- Final presentation.

---

## Git Workflow

Development was organized through individual feature branches and a shared integration branch.

```mermaid
flowchart TD
    A["feature/reda-data-ml-streaming"] --> C["integration/ids-platform"]
    B["feature/othmane-ml-kafka-analytics"] --> C
    C --> D["main"]
```

The final integrated source code is available on the `main` branch.

---

## Limitations and Future Work

The project is an academic intrusion detection prototype.

Current limitations include:

- Historical dataset replay rather than direct live network capture.
- Binary classification instead of detailed attack categorization.
- Hardware-dependent throughput and latency.
- Limited benchmark repetitions.
- Limited evaluation of sustained high-volume traffic.
- Potential generalization limitations when applied to newer network environments.

Future improvements may include:

- Live network traffic capture.
- Multiclass intrusion detection.
- Real-world external validation.
- Larger distributed Spark clusters.
- Kafka replication and high availability.
- Advanced feature drift monitoring.
- Automated model retraining.
- Extended load and saturation testing.
- Containerized deployment.
- Production-grade monitoring and security.

---

## References

- CICIDS2017: https://www.unb.ca/cic/datasets/ids-2017.html
- Apache Spark: https://spark.apache.org/
- Spark MLlib: https://spark.apache.org/mllib/
- Spark GraphX: https://spark.apache.org/graphx/
- Apache Kafka: https://kafka.apache.org/
- Apache Hadoop: https://hadoop.apache.org/

---

## Conclusion

This project demonstrates the integration of distributed data processing, graph analytics, Machine Learning, event streaming, persistent storage and security monitoring within a unified intrusion detection platform.

It combines the major concepts studied in the Mega Data II module and illustrates their application to a practical cybersecurity use case.

Developed by **Reda El Alami Idrissi** and **Othmane Baddir** at Université Euromed de Fès.
