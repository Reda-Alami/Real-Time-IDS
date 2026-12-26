package ids.storage

import ids.common.PredictionSchema
import ids.config.ProjectConfig

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

object RejectedEventSink {

  def start(
             rejected: DataFrame,

             outputPath: String =
             ProjectConfig.HDFS_REJECTED_PATH,

             checkpointPath: String =
             s"${ProjectConfig.HDFS_CHECKPOINT_PATH}/rejected",

             trigger: Trigger =
             Trigger.ProcessingTime(
               ProjectConfig.TRIGGER_INTERVAL
             )
           ): StreamingQuery = {

    HdfsParquetSink.start(

      events = rejected,

      expectedSchema = PredictionSchema.REJECTED_SCHEMA,

      outputPath = outputPath,

      checkpointPath = checkpointPath,

      queryName = "ids_rejected_events",

      trigger = trigger
    )
  }
}