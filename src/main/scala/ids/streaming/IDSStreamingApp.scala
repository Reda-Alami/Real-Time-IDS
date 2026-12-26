package ids.streaming

import ids.common.ModelContract
import ids.config.ProjectConfig

import ids.storage.{
  PredictionSink,
  RejectedEventSink
}

import org.apache.spark.sql.SparkSession

import org.apache.spark.sql.streaming.{
  StreamingQuery,
  Trigger
}

import scala.util.control.NonFatal

object IDSStreamingApp {

  // ====================================
  // RUNNING STREAMING QUERIES
  // ====================================

  case class RunningQueries(

                             predictions: StreamingQuery,

                             rejected: StreamingQuery
                           ) {

    def stop(): Unit = {

      try {

        if (predictions.isActive) {

          predictions.stop()
        }

      } finally {

        if (rejected.isActive) {

          rejected.stop()
        }
      }
    }

    def awaitCompletion(
                         timeoutMs: Long
                       ): Unit = {

      require(
        predictions.awaitTermination(timeoutMs),
        "Prediction query timed out"
      )

      require(
        rejected.awaitTermination(timeoutMs),
        "Rejected query timed out"
      )
    }
  }

  // ====================================
  // START IDS PIPELINE
  // ====================================

  def start(
             spark: SparkSession,

             modelPath: String,

             bootstrapServers: String,

             topic: String,

             startingOffsets: String,

             hdfsBasePath: String,

             trigger: Trigger
           ): RunningQueries = {

    println("====================================")
    println("REAL-TIME INTRUSION DETECTION SYSTEM")
    println("====================================")

    println(s"Model path: $modelPath")

    println(s"Kafka servers: $bootstrapServers")

    println(s"Kafka topic: $topic")

    println(s"Starting offsets: $startingOffsets")

    println(s"HDFS base path: $hdfsBasePath")

    val basePath = hdfsBasePath.stripSuffix("/")

    // ====================================
    // 1. LOAD TRAINED ML MODEL
    // ====================================

    val loadedModel = StreamingModelLoader.load(

      spark,

      modelPath
    )

    // ====================================
    // 2. KAFKA STREAMING SOURCE
    // ====================================

    val kafkaEvents = KafkaEventSource.read(

      spark = spark,

      bootstrapServers = bootstrapServers,

      topic = topic,

      startingOffsets = startingOffsets,

      maxOffsetsPerTrigger =
        ProjectConfig.MAX_OFFSETS_PER_TRIGGER
    )

    // ====================================
    // 3. JSON PARSING
    // ====================================

    val parsedEvents =
      EventParser.parse(kafkaEvents)

    // ====================================
    // 4. EVENT VALIDATION
    // ====================================

    val validatedEvents =
      EventValidator.validate(parsedEvents)

    val validEvents =
      EventValidator.validRecords(validatedEvents)

    val rejectedEvents =
      EventValidator.rejectedRecords(validatedEvents)

    // ====================================
    // 5. MACHINE LEARNING INFERENCE
    // ====================================

    val predictions = StreamingInference.predict(

      validEvents,

      loadedModel
    )

    // ====================================
    // 6. START HDFS PREDICTION SINK
    // ====================================

    val predictionQuery = PredictionSink.start(

      predictions = predictions,

      outputPath = s"$basePath/predictions",

      checkpointPath =
        s"$basePath/checkpoints/predictions",

      trigger = trigger
    )

    // ====================================
    // 7. START HDFS REJECTED SINK
    // ====================================

    try {

      val rejectedQuery = RejectedEventSink.start(

        rejected = rejectedEvents,

        outputPath = s"$basePath/rejected",

        checkpointPath =
          s"$basePath/checkpoints/rejected",

        trigger = trigger
      )

      println("====================================")

      println("IDS STREAMING PIPELINE STARTED")

      println("====================================")

      println(
        s"Selected model: ${loadedModel.manifest.model_name}"
      )

      println(
        s"Model version: ${loadedModel.manifest.model_version}"
      )

      println(
        s"Decision threshold: ${loadedModel.manifest.decision_threshold}"
      )

      println(s"Prediction query: ${predictionQuery.id}")

      println(s"Rejected query: ${rejectedQuery.id}")

      RunningQueries(

        predictions = predictionQuery,

        rejected = rejectedQuery
      )

    } catch {

      case NonFatal(error) =>

        if (predictionQuery.isActive) {

          predictionQuery.stop()
        }

        throw error
    }
  }

  // ====================================
  // APPLICATION ENTRY POINT
  // ====================================

  def main(args: Array[String]): Unit = {

    val modelPath = args.headOption.getOrElse(

      ModelContract.BEST_MODEL_PATH
    )

    val topic = args.lift(1).getOrElse(

      ProjectConfig.NETWORK_EVENTS_TOPIC
    )

    val hdfsBasePath = args.lift(2).getOrElse(

      ProjectConfig.HDFS_BASE_PATH
    )

    val startingOffsets = args.lift(3).getOrElse(

      "earliest"
    )

    val spark = SparkSession.builder()

      .appName(ProjectConfig.APP_NAME)

      .master(ProjectConfig.SPARK_MASTER)

      .config("spark.sql.shuffle.partitions", "4")

      .config("spark.sql.session.timeZone", "UTC")

      .config("spark.sql.adaptive.enabled", "false")

      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val queries = start(

        spark = spark,

        modelPath = modelPath,

        bootstrapServers =
          ProjectConfig.KAFKA_BOOTSTRAP_SERVERS,

        topic = topic,

        startingOffsets = startingOffsets,

        hdfsBasePath = hdfsBasePath,

        trigger = Trigger.ProcessingTime(
          ProjectConfig.TRIGGER_INTERVAL
        )
      )

      try {

        println("====================================")

        println("IDS IS LISTENING FOR NETWORK EVENTS")

        println("Press Ctrl+C to stop the application")

        println("====================================")

        spark.streams.awaitAnyTermination()

      } finally {

        queries.stop()
      }

    } finally {

      spark.stop()
    }
  }
}