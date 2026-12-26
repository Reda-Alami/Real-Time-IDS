package ids.streaming

import ids.common.{
  EventSchema,
  ModelContract,
  PredictionSchema
}

import ids.config.ProjectConfig

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

import java.nio.file.Files

import scala.collection.JavaConverters._

object StreamingInferenceTest {

  private def verifyPredictions(
                                 predictions: DataFrame,
                                 loaded: StreamingModelLoader.LoadedModel
                               ): Unit = {

    require(
      predictions.columns.sameElements(
        PredictionSchema.PREDICTION_COLUMNS
      )
    )

    require(predictions.count() == 100L)

    require(
      predictions.select("event_id").distinct().count() == 100L
    )

    val invalidPredictions = predictions.filter(

      col("prediction").isNull ||

        !col("prediction").isin(0.0, 1.0) ||

        col("attack_probability").isNull ||

        isnan(col("attack_probability")) ||

        !col("attack_probability").between(0.0, 1.0)

    ).count()

    require(invalidPredictions == 0L)

    val threshold = loaded.manifest.decision_threshold

    val thresholdMismatches = predictions
      .filter(

        col("prediction") =!= when(

          col("attack_probability") > threshold,

          lit(1.0)

        ).otherwise(lit(0.0))

      ).count()

    require(thresholdMismatches == 0L)

    val invalidClasses = predictions.filter(
      col("predicted_class").isNull ||
        col("predicted_class") =!= when(
          col("prediction") === 1.0,
          lit(PredictionSchema.ATTACK_CLASS)
        ).otherwise(lit(PredictionSchema.BENIGN_CLASS))
    ).count()

    require(invalidClasses == 0L)

    val invalidMetadata = predictions.filter(

      col("model_name").isNull ||

        col("model_name") =!= loaded.manifest.model_name ||

        col("model_version").isNull ||

        col("model_version") =!= loaded.manifest.model_version

    ).count()

    require(invalidMetadata == 0L)

    val invalidTimestamps = predictions.filter(

      col("processed_at").isNull ||

        col("latency_ms").isNull ||

        col("latency_ms") < 0L

    ).count()

    require(invalidTimestamps == 0L)

    println("Prediction count: 100")

    println("Invalid predictions: 0")

    println("Threshold mismatches: 0")

    println("Class mapping: SUCCESS")

    println("Model traceability: SUCCESS")

    println("Latency verification: SUCCESS")
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()

      .appName("IDS - Streaming Inference Test")

      .master(ProjectConfig.SPARK_MASTER)

      .config("spark.sql.shuffle.partitions", "4")

      .config("spark.sql.session.timeZone", "UTC")

      .config("spark.sql.adaptive.enabled", "false")

      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val temporaryRoot =
      Files.createTempDirectory("ids-inference-test-")

    val inputPath =
      temporaryRoot.resolve("input").toUri.toString

    val checkpointPath =
      temporaryRoot.resolve("checkpoint").toUri.toString

    val queryName =
      s"ids_inference_${System.nanoTime()}"

    try {

      println("====================================")
      println("IDS - STREAMING INFERENCE TEST")
      println("====================================")

      // ====================================
      // 1. LOAD TRAINED MODEL
      // ====================================

      val modelPath = args.headOption.getOrElse(

        ModelContract.modelPath(
          ModelContract.RANDOM_FOREST
        )
      )

      val loaded =
        StreamingModelLoader.load(spark, modelPath)

      // ====================================
      // 2. PREPARE LABEL-FREE EVENTS
      // ====================================

      val sample = spark.read

        .parquet(ProjectConfig.VALIDATION_DATA_PATH)

        .limit(100)

        .select(
          EventSchema.FEATURE_FIELDS
            .map(field => col(field.name)): _*
        )

        .withColumn(
          "event_id",
          concat(
            lit("inference-test-"),
            monotonically_increasing_id().cast("string")
          )
        )

        .withColumn(
          "schema_version",
          lit(EventSchema.SCHEMA_VERSION)
        )

        .withColumn(
          "flow_id",
          col("event_id")
        )

        .withColumn(
          "source_ip",
          lit("192.168.1.10")
        )

        .withColumn(
          "destination_ip",
          lit("192.168.1.20")
        )

        .withColumn(
          "source_port",
          lit(12345)
        )

        .withColumn(
          "destination_port",
          lit(443)
        )

        .withColumn(
          "protocol",
          lit(6)
        )

        .withColumn(
          "timestamp_raw",
          lit("7/7/2017 10:00")
        )

        .withColumn(
          "published_at",
          current_timestamp()
        )

        .withColumn(
          "kafka_timestamp",
          current_timestamp()
        )

      require(!sample.columns.contains("label"))

      require(!sample.columns.contains("binary_label"))

      // Materialize the sample once.
      // Both batch and streaming use identical events.

      sample

        .coalesce(1)

        .write

        .mode("overwrite")

        .parquet(inputPath)

      val batchInput = spark.read.parquet(inputPath)

      require(batchInput.count() == 100L)

      println("Label-free test events: 100")

      // ====================================
      // 3. BATCH INFERENCE
      // ====================================

      println("========== BATCH INFERENCE ==========")

      val batchPredictions = StreamingInference

        .predict(batchInput, loaded)

        .cache()

      try {

        verifyPredictions(
          batchPredictions,
          loaded
        )

        println("Batch inference: SUCCESS")

        // ====================================
        // 4. STRUCTURED STREAMING INPUT
        // ====================================

        println("========== STREAMING INFERENCE ==========")

        val streamingInput = spark.readStream

          .schema(batchInput.schema)

          .parquet(inputPath)

        require(streamingInput.isStreaming)

        val streamingPredictions =
          StreamingInference.predict(
            streamingInput,
            loaded
          )

        require(streamingPredictions.isStreaming)

        // ====================================
        // 5. EXECUTE STREAMING QUERY
        // ====================================

        val query = streamingPredictions.writeStream

          .format("memory")

          .queryName(queryName)

          .outputMode("append")

          .option(
            "checkpointLocation",
            checkpointPath
          )

          .trigger(Trigger.AvailableNow())

          .start()

        try {

          require(
            query.awaitTermination(180000L),
            "Streaming inference test timed out"
          )

        } finally {

          if (query.isActive) {

            query.stop()
          }
        }

        val streamingResults =
          spark.table(queryName)

        verifyPredictions(
          streamingResults,
          loaded
        )

        // ====================================
        // 6. BATCH-STREAMING CONSISTENCY
        // ====================================

        val batchComparison = batchPredictions.select(
          col("event_id"),
          col("prediction").as("batch_prediction"),
          col("attack_probability").as(
            "batch_probability"
          )
        )

        val streamingComparison = streamingResults.select(
          col("event_id"),
          col("prediction").as("stream_prediction"),
          col("attack_probability").as(
            "stream_probability"
          )
        )

        val compared = batchComparison.join(

          streamingComparison,

          Seq("event_id"),

          "inner"
        )

        require(compared.count() == 100L)

        val mismatches = compared.filter(

          col("batch_prediction") =!=
            col("stream_prediction") ||

            abs(
              col("batch_probability") -
                col("stream_probability")
            ) > 1e-9

        ).count()

        require(
          mismatches == 0L,
          "Batch/streaming prediction mismatch"
        )

        println(
          s"Batch/streaming mismatches: $mismatches"
        )

        println("Batch/streaming consistency: SUCCESS")

        // ====================================
        // 7. FINAL RESULTS
        // ====================================

        println("========== PREDICTION SCHEMA ==========")

        streamingResults.printSchema()

        println("========== SAMPLE PREDICTIONS ==========")

        streamingResults

          .select(
            "event_id",
            "prediction",
            "predicted_class",
            "attack_probability",
            "model_name",
            "latency_ms"
          )

          .show(10, false)

        println("========== CLASS DISTRIBUTION ==========")

        streamingResults

          .groupBy("predicted_class")

          .count()

          .show(false)

        println("========== LATENCY SUMMARY ==========")

        streamingResults.agg(

          min("latency_ms").as("min_latency_ms"),

          avg("latency_ms").as("avg_latency_ms"),

          max("latency_ms").as("max_latency_ms")

        ).show(false)

        println("====================================")

        println("ALL STREAMING INFERENCE TESTS PASSED")

        println("====================================")

      } finally {

        batchPredictions.unpersist(blocking = true)
      }

    } finally {

      spark.stop()

      // Delete only files created by this test.

      val paths = Files.walk(temporaryRoot)

      val generatedFiles = try {

        paths.iterator().asScala.toVector

      } finally {

        paths.close()
      }

      generatedFiles
        .sortBy(path => -path.getNameCount)
        .foreach(path => Files.deleteIfExists(path))
    }
  }
}