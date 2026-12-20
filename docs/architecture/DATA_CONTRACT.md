
# Data Contract — Real-Time IDS

## 1. Dataset

- Dataset: CICIDS2017 TrafficLabelling
- Source format: CSV
- Number of files: 8
- Raw records: 3,119,345
- Raw columns: 85
- Malformed CSV records: 0
- Records without labels: 288,602
- Labelled records before deduplication: 2,830,743
- Original valid classes: 15

## 2. Data Quality

- Duplicate column: fwd_header_length
- Duplicate column mismatches: 0
- Missing numeric cells: 22,799,558
- NaN cells: 1,358
- Infinite cells: 4,376
- Invalid numeric cells: 0
- Label encoding errors: 2,180

## 3. Cleaning Rules

- Normalize column names using snake_case.
- Remove leading and trailing whitespace.
- Remove the second fwd_header_length column.
- Exclude records with missing or unknown labels.
- Normalize Web Attack labels.
- Convert NaN and Infinity into null values.
- Validate numerical types and metadata.
- Detect duplicate records and conflicting labels.
- Preserve cleaning statistics for traceability.
- Do not modify the original CSV files.

## 4. Label Mapping

- BENIGN: 0.0
- Known attack categories: 1.0
- Missing or unknown labels: excluded

Original label: label
Binary target: binary_label

The original attack category must be preserved
for offline evaluation.

## 5. Metadata

- event_id
- flow_id
- source_ip
- source_port
- destination_ip
- destination_port
- protocol
- timestamp_raw
- source_file

IP addresses, flow identifiers and timestamps
must not be included in the feature vector.

Historical timestamps must not be assigned
a timezone without verified information.

## 6. Feature Engineering

- Source numerical candidates: 79
- Initial baseline: 76 flow statistics
- Ports and protocol: optional experiments
- Missing rate values: median imputation
- Feature output column: features

Feature selection must use training data only.

All fitted transformations must be persisted
with the selected classification model.

## 7. Dataset Splitting

- Training target ratio: 70%
- Validation target ratio: 15%
- Testing target ratio: 15%
- Random seed: 42

Duplicate records must not cross dataset splits.

Identical feature signatures and related flows
must be considered during group-based splitting.

Conflicting labels must be investigated.

Class distributions and actual split ratios
must be reported.

## 8. Processed Data

Format: Parquet

- data/processed/train
- data/processed/validation
- data/processed/test
- data/replay

The replay dataset must contain inference inputs
without exposing ground-truth labels to the model.

The test dataset must not be used for model tuning.

## 9. Quality Reports

- results/eda
- results/quality

The final record counts will be established
after cleaning and deduplication.
