package ids.storage

import ids.common.PredictionSchema
import ids.config.ProjectConfig

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

object PredictionSink {

  def start(
             predictions: DataFrame,

             outputPath: String =
             ProjectConfig.HDFS_PREDICTIONS_PATH,

             checkpointPath: String =
             s"${ProjectConfig.HDFS_CHECKPOINT_PATH}/predictions",

             trigger: Trigger =
             Trigger.ProcessingTime(
               ProjectConfig.TRIGGER_INTERVAL
             )
           ): StreamingQuery = {

    HdfsParquetSink.start(

      events = predictions,

      expectedSchema = PredictionSchema.SCHEMA,

      outputPath = outputPath,

      checkpointPath = checkpointPath,

      queryName = "ids_predictions",

      trigger = trigger
    )
  }
}