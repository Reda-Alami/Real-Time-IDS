package ids.config

object ProjectConfig {

  // Application

  val APP_NAME = "Real-Time Intrusion Detection System"

  val SPARK_MASTER = "local[2]"

  val RANDOM_SEED = 42L

  // Dataset paths

  val RAW_DATA_PATH: String =
    sys.env.getOrElse(
      "IDS_RAW_DATA_PATH",
      "data/raw"
    )

  val PROCESSED_DATA_PATH =
    "data/processed"

  val REPLAY_DATA_PATH =
    "data/replay"

  val TRAIN_DATA_PATH =
    s"$PROCESSED_DATA_PATH/train"

  val VALIDATION_DATA_PATH =
    s"$PROCESSED_DATA_PATH/validation"

  val TEST_DATA_PATH =
    s"$PROCESSED_DATA_PATH/test"

  // Dataset split

  val TRAIN_RATIO = 0.70

  val VALIDATION_RATIO = 0.15

  val TEST_RATIO = 0.15

  // Machine Learning

  val ORIGINAL_LABEL_COL = "label"

  val LABEL_COL = "binary_label"

  val FEATURES_COL = "features"

  val PREDICTION_COL = "prediction"

  val PROBABILITY_COL = "probability"

  val NORMAL_LABEL = 0.0

  val ATTACK_LABEL = 1.0

  val CV_FOLDS = 3

  val CV_PARALLELISM = 1

  // Model paths

  val MODEL_PATH = "models"

  val BEST_MODEL_PATH =
    s"$MODEL_PATH/best_pipeline"

  // Kafka

  val KAFKA_BOOTSTRAP_SERVERS =
    sys.env.getOrElse(
      "IDS_KAFKA_SERVERS",
      "localhost:9092"
    )

  val NETWORK_EVENTS_TOPIC =
    "network-events"

  val INTRUSION_ALERTS_TOPIC =
    "intrusion-alerts"

  val KAFKA_PARTITIONS = 3

  val KAFKA_REPLICATION_FACTOR = 1

  // Streaming

  val TRIGGER_INTERVAL = "5 seconds"

  val WINDOW_DURATION = "10 seconds"

  val WATERMARK_DELAY = "30 seconds"

  val MAX_OFFSETS_PER_TRIGGER = 5000L

  // HDFS

  val HDFS_BASE_PATH =
    sys.env.getOrElse(
      "IDS_HDFS_BASE_PATH",
      "hdfs://localhost:9000/ids"
    )

  val HDFS_EVENTS_PATH =
    s"$HDFS_BASE_PATH/events"

  val HDFS_PREDICTIONS_PATH =
    s"$HDFS_BASE_PATH/predictions"

  val HDFS_ALERTS_PATH =
    s"$HDFS_BASE_PATH/alerts"

  val HDFS_REJECTED_PATH =
    s"$HDFS_BASE_PATH/rejected"

  val HDFS_AGGREGATIONS_PATH =
    s"$HDFS_BASE_PATH/aggregations"

  val HDFS_CHECKPOINT_PATH =
    s"$HDFS_BASE_PATH/checkpoints"

  // Results

  val EDA_OUTPUT_PATH =
    "results/eda"

  val QUALITY_OUTPUT_PATH =
    "results/quality"

  val EVALUATION_OUTPUT_PATH =
    "results/evaluation"

  val BENCHMARK_OUTPUT_PATH =
    "results/benchmarks"
}