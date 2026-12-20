package ids.config

object HDFSConfig {

  val BASE_PATH: String =
    ProjectConfig.HDFS_BASE_PATH

  val EVENTS_PATH: String =
    ProjectConfig.HDFS_EVENTS_PATH

  val PREDICTIONS_PATH: String =
    ProjectConfig.HDFS_PREDICTIONS_PATH

  val ALERTS_PATH: String =
    ProjectConfig.HDFS_ALERTS_PATH

  val REJECTED_PATH: String =
    ProjectConfig.HDFS_REJECTED_PATH

  val AGGREGATIONS_PATH: String =
    ProjectConfig.HDFS_AGGREGATIONS_PATH

  val CHECKPOINT_PATH: String =
    ProjectConfig.HDFS_CHECKPOINT_PATH

  val STORAGE_FORMAT = "parquet"

  val COMPRESSION = "snappy"

  def checkpointFor(queryName: String): String = {

    s"$CHECKPOINT_PATH/$queryName"
  }
}