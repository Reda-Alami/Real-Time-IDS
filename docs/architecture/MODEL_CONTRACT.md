
# Model Contract — Real-Time IDS

## 1. Machine Learning Objective

Binary network intrusion classification.

- Normal traffic: 0.0
- Suspicious traffic: 1.0

Framework: Apache Spark MLlib 3.5.0
Language: Scala 2.12.18

## 2. Classification Models

Reda:

- Logistic Regression
- Random Forest

Othmane:

- Decision Tree
- Gradient Boosted Trees (optional)

## 3. Common Pipeline

Raw numerical features
-> Invalid value normalization
-> Median imputation
-> Feature selection
-> VectorAssembler
-> Classification model
-> Prediction and probability

Model-specific transformations are allowed
when included in the persisted pipeline.

All fitted preprocessing stages must be
trained exclusively on training data.

The inference pipeline must not require
binary_label or the original label.

## 4. Common Column Names

- Target: binary_label
- Feature vector: features
- Prediction: prediction
- Raw prediction: rawPrediction
- Probability vector: probability
- Optional training weight: class_weight

Attack probability: probability(1)

## 5. Training Protocol

- Shared training, validation and test datasets
- Random seed: 42
- Class weighting experiments
- Hyperparameter tuning
- Validation-based model selection
- Final evaluation on the held-out test set

Class weights must be calculated using
training data only.

No test data may influence model selection
or decision threshold optimization.

## 6. Evaluation Metrics

- Accuracy
- Attack Precision
- Attack Recall
- Attack F1-Score
- Macro F1-Score
- False Positive Rate
- ROC-AUC
- PR-AUC
- Confusion Matrix
- Training Time
- Inference Time

Confusion matrix:

- TP: attack correctly detected
- TN: normal traffic correctly classified
- FP: normal traffic classified as attack
- FN: attack classified as normal traffic

## 7. Model Selection

Primary validation metric: Attack F1-Score.

Additional criteria:

- False Positive Rate
- Attack Recall
- PR-AUC
- Inference latency
- Model complexity

The final choice must be justified
using detection and operational performance.

## 8. Model Persistence

- models/logistic_regression
- models/random_forest
- models/decision_tree
- models/gradient_boosted_trees
- models/best_pipeline

Persistence format: Spark PipelineModel.

A manifest must accompany the selected model.

## 9. Model Manifest

Required metadata:

- model_name
- model_version
- schema_version
- spark_version
- feature_columns
- feature_count
- label_mapping
- hyperparameters
- training_date
- validation_metrics
- decision_threshold
- dataset_version

## 10. Streaming Inference

The saved PipelineModel must be loaded
once at application startup.

The fitted transformations must be reused
without retraining during streaming.

Expected output:

- prediction
- probability
- predicted_class
- attack_probability
- model_version

## 11. Compatibility Tests

- Pipeline save and reload
- Missing value handling
- Feature schema validation
- Batch and streaming prediction consistency
- Invalid event isolation
- Model manifest validation

## 12. Evaluation Outputs

- results/evaluation
- results/benchmarks

All experiments must be reproducible.
