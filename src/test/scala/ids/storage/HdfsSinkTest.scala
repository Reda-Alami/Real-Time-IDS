package ids.storage

import ids.common.PredictionSchema
import ids.config.ProjectConfig

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

import java.nio.file.Files
import java.util.UUID

import scala.collection.JavaConverters._

object HdfsSinkTest {

  private def awaitQuery(
                          query: StreamingQuery
                        ): Unit = {

    try {

      require(
        query.awaitTermination(120000L),
        "Streaming sink test timed out"
      )

    } finally {

      if (query.isActive) {

        query.stop()
      }
    }
  }

  // ====================================
  // GENERATE SYNTHETIC PREDICTIONS
  // ====================================

  private def predictions(
                           spark: SparkSession,
                           from: Long,
                           until: Long
                         ): DataFrame = {

    val columns = PredictionSchema.SCHEMA.fields.map { field =>

      val value = field.name match {

        case "schema_version" =>
          lit("1.0")

        case "event_id" =>
          concat(lit("sink-test-"), col("id"))

        case "flow_id" =>
          concat(lit("flow-"), col("id"))

        case "source_ip" =>
          lit("192.168.1.10")

        case "destination_ip" =>
          lit("192.168.1.20")

        case "source_port" =>
          lit(12345)

        case "destination_port" =>
          lit(443)

        case "protocol" =>
          lit(6)

        case "timestamp_raw" =>
          lit("7/7/2017 10:00")

        case "published_at" =>
          to_timestamp(lit("2026-12-23 12:00:00"))

        case "kafka_timestamp" =>
          to_timestamp(lit("2026-12-23 12:00:00"))

        case "processed_at" =>
          to_timestamp(lit("2026-12-23 12:00:01"))

        case "prediction" =>
          when(
            col("id") % 2L === 0L,
            lit(0.0)
          ).otherwise(lit(1.0))

        case "predicted_class" =>
          when(
            col("id") % 2L === 0L,
            lit(PredictionSchema.BENIGN_CLASS)
          ).otherwise(
            lit(PredictionSchema.ATTACK_CLASS)
          )

        case "attack_probability" =>
          when(
            col("id") % 2L === 0L,
            lit(0.03)
          ).otherwise(lit(0.97))

        case "model_name" =>
          lit("random_forest")

        case "model_version" =>
          lit("1.0.0")

        case "latency_ms" =>
          lit(1000L)

        case other =>
          throw new IllegalArgumentException(
            s"Unexpected field: $other"
          )
      }

      value.cast(field.dataType).as(field.name)
    }

    spark.range(from, until)
      .select(columns: _*)
  }

  // ====================================
  // GENERATE REJECTED EVENTS
  // ====================================

  private def rejected(
                        spark: SparkSession,
                        from: Long,
                        until: Long
                      ): DataFrame = {

    spark.range(from, until)

      .select(

        when(
          col("id") === 0L,
          lit(null).cast("string")
        ).otherwise(
          lit("""{"invalid":true}""")
        ).as("raw_message"),

        when(
          col("id") === 0L,
          lit("EMPTY_MESSAGE")
        ).otherwise(
          lit("MISSING_METADATA:event_id")
        ).as("rejection_reason"),

        current_timestamp().as("rejected_at"),

        lit(0).as("kafka_partition"),

        col("id").as("kafka_offset")
      )
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()

      .appName("IDS - HDFS Sink Test")

      .master(ProjectConfig.SPARK_MASTER)

      .config("spark.sql.shuffle.partitions", "2")

      .config("spark.sql.adaptive.enabled", "false")

      .config("spark.sql.session.timeZone", "UTC")

      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val runId = UUID.randomUUID().toString

    val hdfsTestRoot =
      s"${ProjectConfig.HDFS_BASE_PATH}/sink-tests/$runId"

    val predictionPath =
      s"$hdfsTestRoot/predictions"

    val rejectedPath =
      s"$hdfsTestRoot/rejected"

    val predictionCheckpoint =
      s"$hdfsTestRoot/checkpoints/predictions"

    val rejectedCheckpoint =
      s"$hdfsTestRoot/checkpoints/rejected"

    val localRoot =
      Files.createTempDirectory("ids-sink-test-")

    val predictionInput =
      localRoot.resolve("predictions-input")
        .toUri.toString

    val rejectedInput =
      localRoot.resolve("rejected-input")
        .toUri.toString

    try {

      println("====================================")
      println("IDS - HDFS SINK TEST")
      println("====================================")

      println(s"Test run: $runId")

      println(s"HDFS test root: $hdfsTestRoot")

      // ====================================
      // 1. FIRST PREDICTION WRITE
      // ====================================

      predictions(spark, 0L, 3L)
        .coalesce(1)
        .write
        .mode("overwrite")
        .parquet(predictionInput)

      def predictionStream: DataFrame = {

        spark.readStream
          .schema(PredictionSchema.SCHEMA)
          .parquet(predictionInput)
      }

      awaitQuery(

        PredictionSink.start(

          predictions = predictionStream,

          outputPath = predictionPath,

          checkpointPath = predictionCheckpoint,

          trigger = Trigger.AvailableNow()
        )
      )

      val firstPredictionCount =
        spark.read.parquet(predictionPath).count()

      require(firstPredictionCount == 3L)

      println("First prediction write: SUCCESS")

      // ====================================
      // 2. RECOVER PREDICTION CHECKPOINT
      // ====================================

      predictions(spark, 3L, 5L)
        .coalesce(1)
        .write
        .mode("append")
        .parquet(predictionInput)

      awaitQuery(

        PredictionSink.start(

          predictions = predictionStream,

          outputPath = predictionPath,

          checkpointPath = predictionCheckpoint,

          trigger = Trigger.AvailableNow()
        )
      )

      val finalPredictions =
        spark.read.parquet(predictionPath)

      require(finalPredictions.count() == 5L)

      require(
        finalPredictions
          .select("event_id")
          .distinct()
          .count() == 5L
      )

      println("Prediction checkpoint recovery: SUCCESS")

      // ====================================
      // 3. FIRST REJECTED EVENT WRITE
      // ====================================

      rejected(spark, 0L, 2L)
        .coalesce(1)
        .write
        .mode("overwrite")
        .parquet(rejectedInput)

      def rejectedStream: DataFrame = {

        spark.readStream
          .schema(PredictionSchema.REJECTED_SCHEMA)
          .parquet(rejectedInput)
      }

      awaitQuery(

        RejectedEventSink.start(

          rejected = rejectedStream,

          outputPath = rejectedPath,

          checkpointPath = rejectedCheckpoint,

          trigger = Trigger.AvailableNow()
        )
      )

      val firstRejectedCount =
        spark.read.parquet(rejectedPath).count()

      require(firstRejectedCount == 2L)

      println("First rejected event write: SUCCESS")

      // ====================================
      // 4. RECOVER REJECTED CHECKPOINT
      // ====================================

      rejected(spark, 2L, 3L)
        .coalesce(1)
        .write
        .mode("append")
        .parquet(rejectedInput)

      awaitQuery(

        RejectedEventSink.start(

          rejected = rejectedStream,

          outputPath = rejectedPath,

          checkpointPath = rejectedCheckpoint,

          trigger = Trigger.AvailableNow()
        )
      )

      val finalRejected =
        spark.read.parquet(rejectedPath)

      require(finalRejected.count() == 3L)

      require(
        finalRejected.select(
          "kafka_partition",
          "kafka_offset"
        ).distinct().count() == 3L
      )

      require(
        finalRejected
          .filter(col("raw_message").isNull)
          .count() == 1L
      )

      println("Rejected checkpoint recovery: SUCCESS")

      // ====================================
      // 5. VERIFY PERSISTED SCHEMAS
      // ====================================

      require(
        finalPredictions.columns.sameElements(
          PredictionSchema.PREDICTION_COLUMNS
        )
      )

      require(
        finalRejected.columns.sameElements(
          PredictionSchema.REJECTED_COLUMNS
        )
      )

      PredictionSchema.SCHEMA.fields.foreach { field =>

        require(
          finalPredictions.schema(field.name).dataType ==
            field.dataType
        )
      }

      PredictionSchema.REJECTED_SCHEMA.fields.foreach { field =>

        require(
          finalRejected.schema(field.name).dataType ==
            field.dataType
        )
      }

      println("Persisted schema verification: SUCCESS")

      // ====================================
      // 6. DISPLAY HDFS CONTENT
      // ====================================

      println("========== HDFS PREDICTIONS ==========")

      finalPredictions.select(

        "event_id",
        "predicted_class",
        "attack_probability",
        "model_name",
        "latency_ms"

      ).orderBy("event_id").show(false)

      println("========== HDFS REJECTED EVENTS ==========")

      finalRejected
        .orderBy("kafka_offset")
        .show(false)

      // ====================================
      // FINAL SUMMARY
      // ====================================

      println("====================================")

      println("Prediction records: 5")

      println("Unique prediction records: 5")

      println("Rejected records: 3")

      println("Unique rejected Kafka offsets: 3")

      println("Duplicate records after recovery: 0")

      println(s"HDFS test root: $hdfsTestRoot")

      println("ALL HDFS SINK TESTS PASSED")

      println("====================================")

    } finally {

      spark.streams.active.foreach(_.stop())

      spark.stop()

      // Remove only the temporary local test input.

      val paths = Files.walk(localRoot)

      val files = try {

        paths.iterator().asScala.toVector

      } finally {

        paths.close()
      }

      files
        .sortBy(path => -path.getNameCount)
        .foreach(path => Files.deleteIfExists(path))
    }
  }
}