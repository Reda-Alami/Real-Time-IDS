package ids.streaming

import ids.common.{
  EventSchema,
  ModelContract,
  PredictionSchema
}

import ids.config.ProjectConfig

import org.apache.kafka.clients.admin.{
  AdminClient,
  NewTopic
}

import org.apache.kafka.clients.producer.{
  KafkaProducer,
  ProducerRecord
}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

import java.util.{Collections, Properties, UUID}
import java.util.concurrent.TimeUnit

import ids.monitoring.{
  StreamingMetrics,
  LatencyBenchmark
}

object IDSStreamingIntegrationTest {

  // ====================================
  // TEST MESSAGE CONTRACT
  // ====================================

  case class TestMessage(

                          key: String,

                          rawMessage: String,

                          expectedEventId: Option[String],

                          expectedRejection: Option[String]
                        )

  case class PublishedMessage(

                               message: TestMessage,

                               partition: Int,

                               offset: Long
                             )

  // ====================================
  // CREATE DEDICATED KAFKA TOPIC
  // ====================================

  private def createTopic(
                           bootstrapServers: String,
                           topic: String
                         ): Unit = {

    val properties = new Properties()

    properties.put(
      "bootstrap.servers",
      bootstrapServers
    )

    val admin = AdminClient.create(properties)

    try {

      val newTopic = new NewTopic(

        topic,

        1,

        1.toShort
      )

      admin.createTopics(
        Collections.singletonList(newTopic)
      ).all().get(
        30L,
        TimeUnit.SECONDS
      )

      println(s"Kafka test topic created: $topic")

    } finally {

      admin.close()
    }
  }

  // ====================================
  // PUBLISH TEST MESSAGES
  // ====================================

  private def publish(
                       bootstrapServers: String,
                       topic: String,
                       messages: Seq[TestMessage]
                     ): Seq[PublishedMessage] = {

    val properties = new Properties()

    properties.put(
      "bootstrap.servers",
      bootstrapServers
    )

    properties.put(
      "key.serializer",
      "org.apache.kafka.common.serialization.StringSerializer"
    )

    properties.put(
      "value.serializer",
      "org.apache.kafka.common.serialization.StringSerializer"
    )

    properties.put("acks", "all")

    properties.put("enable.idempotence", "true")

    val producer =
      new KafkaProducer[String, String](properties)

    try {

      val published = messages.map { message =>

        val record = new ProducerRecord[String, String](

          topic,

          message.key,

          message.rawMessage
        )

        val metadata = producer.send(record).get(

          30L,

          TimeUnit.SECONDS
        )

        println(
          s"Published: ${message.key}, " +
            s"partition=${metadata.partition()}, " +
            s"offset=${metadata.offset()}"
        )

        PublishedMessage(

          message,

          metadata.partition(),

          metadata.offset()
        )
      }

      producer.flush()

      published

    } finally {

      producer.close()
    }
  }

  // ====================================
  // BUILD LABEL-FREE VALID EVENTS
  // ====================================

  private def buildValidEvents(
                                spark: SparkSession
                              ): Seq[TestMessage] = {

    val sample = spark.read

      .parquet(ProjectConfig.VALIDATION_DATA_PATH)

      .limit(5)

      .select(
        EventSchema.FEATURE_FIELDS.map(
          field => col(field.name)
        ): _*
      )

      .coalesce(1)

      .withColumn(
        "_index",
        monotonically_increasing_id()
      )

      .withColumn(
        "schema_version",
        lit(EventSchema.SCHEMA_VERSION)
      )

      .withColumn(
        "event_id",
        concat(
          lit("integration-"),
          col("_index").cast("string")
        )
      )

      .withColumn(
        "flow_id",
        concat(
          lit("flow-"),
          col("_index").cast("string")
        )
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

    // Force missing values in the two imputable
    // features for one valid event.

    val prepared = EventSchema.NULLABLE_FEATURES.foldLeft(
      sample
    ) { (df, name) =>

      df.withColumn(

        name,

        when(
          col("_index") === 1L,
          lit(null).cast("double")
        ).otherwise(col(name))
      )
    }

    val jsonEvents = prepared.select(

        col("event_id"),

        to_json(

          struct(
            EventSchema.SCHEMA.fieldNames.map(
              name => col(name)
            ): _*
          ),

          Map(
            "ignoreNullFields" -> "false",
            "timeZone" -> "UTC"
          )

        ).as("raw_message")

      ).orderBy("event_id")

      .collect()

    require(jsonEvents.length == 5)

    jsonEvents.map { row =>

      val eventId =
        row.getAs[String]("event_id")

      TestMessage(

        key = eventId,

        rawMessage =
          row.getAs[String]("raw_message"),

        expectedEventId = Some(eventId),

        expectedRejection = None
      )

    }.toSeq
  }

  // ====================================
  // EXECUTE COMPLETE IDS PIPELINE
  // ====================================

  private def runPipeline(
                           spark: SparkSession,
                           modelPath: String,
                           bootstrapServers: String,
                           topic: String,
                           hdfsBasePath: String
                         ): (UUID, UUID) = {

    val queries = IDSStreamingApp.start(

      spark = spark,

      modelPath = modelPath,

      bootstrapServers = bootstrapServers,

      topic = topic,

      startingOffsets = "earliest",

      hdfsBasePath = hdfsBasePath,

      trigger = Trigger.AvailableNow()
    )

    try {

      queries.awaitCompletion(180000L)

      (
        queries.predictions.id,
        queries.rejected.id
      )

    } finally {

      queries.stop()
    }
  }

  // ====================================
  // VERIFY PERSISTED RESULTS
  // ====================================

  private def verifyResults(
                             spark: SparkSession,
                             hdfsBasePath: String,
                             published: Seq[PublishedMessage]
                           ): Unit = {

    val predictions = spark.read.parquet(

      s"$hdfsBasePath/predictions"
    )

    val rejected = spark.read.parquet(

      s"$hdfsBasePath/rejected"
    )

    val expectedValid = published.filter(
      _.message.expectedEventId.isDefined
    )

    val expectedRejected = published.filter(
      _.message.expectedRejection.isDefined
    )

    val predictionRows = predictions.collect()

    val rejectedRows = rejected.collect()

    // ====================================
    // 1. VERIFY RECORD COUNTS
    // ====================================

    require(
      predictionRows.length == expectedValid.size,
      "Unexpected prediction count"
    )

    require(
      rejectedRows.length == expectedRejected.size,
      "Unexpected rejected count"
    )

    require(
      predictionRows.length + rejectedRows.length ==
        published.size,
      "Event conservation failed"
    )

    // ====================================
    // 2. VERIFY VALID EVENT IDENTIFIERS
    // ====================================

    val expectedIds = expectedValid.flatMap(
      _.message.expectedEventId
    ).toSet

    val actualIds = predictionRows.map(
      _.getAs[String]("event_id")
    ).toSet

    require(
      actualIds == expectedIds,
      "Unexpected prediction identifiers"
    )

    require(
      actualIds.size == predictionRows.length,
      "Duplicate prediction identifiers detected"
    )

    // ====================================
    // 3. VERIFY KAFKA REJECTION OFFSETS
    // ====================================

    val expectedRejectionMap = expectedRejected.map {

      publishedMessage =>

        (
          publishedMessage.partition,
          publishedMessage.offset
        ) -> publishedMessage.message

    }.toMap

    val actualRejectedOffsets = rejectedRows.map {

      row =>

        (
          row.getAs[Int]("kafka_partition"),
          row.getAs[Long]("kafka_offset")
        )
    }.toSet

    require(
      actualRejectedOffsets ==
        expectedRejectionMap.keySet,
      "Unexpected rejected Kafka offsets"
    )

    require(
      actualRejectedOffsets.size == rejectedRows.length,
      "Duplicate rejected messages detected"
    )

    rejectedRows.foreach { row =>

      val key = (

        row.getAs[Int]("kafka_partition"),

        row.getAs[Long]("kafka_offset")
      )

      val expected = expectedRejectionMap(key)

      require(
        row.getAs[String]("rejection_reason") ==
          expected.expectedRejection.get,
        s"Unexpected rejection reason at offset ${key._2}"
      )

      require(
        row.getAs[String]("raw_message") ==
          expected.rawMessage,
        "Original Kafka message was not preserved"
      )

      require(
        row.getAs[java.sql.Timestamp](
          "rejected_at"
        ) != null
      )
    }

    // ====================================
    // 4. VERIFY ML OUTPUT
    // ====================================

    predictionRows.foreach { row =>

      val probability =
        row.getAs[Double]("attack_probability")

      val prediction =
        row.getAs[Double]("prediction")

      require(
        !row.isNullAt(
          row.fieldIndex("attack_probability")
        )
      )

      require(
        !row.isNullAt(
          row.fieldIndex("prediction")
        )
      )

      require(
        !probability.isNaN &&
          probability >= 0.0 &&
          probability <= 1.0
      )

      val expectedPrediction =
        if (probability > 0.5) 1.0
        else 0.0

      require(
        prediction == expectedPrediction,
        "Decision threshold mismatch"
      )

      val expectedClass =
        if (prediction == 1.0)
          PredictionSchema.ATTACK_CLASS
        else
          PredictionSchema.BENIGN_CLASS

      require(
        row.getAs[String]("predicted_class") ==
          expectedClass
      )

      require(
        row.getAs[String]("model_name") ==
          ModelContract.DECISION_TREE
      )

      require(
        row.getAs[String]("model_version") ==
          "1.0.0"
      )
    }

    // ====================================
    // 5. VERIFY OUTPUT SCHEMAS
    // ====================================

    require(
      predictions.columns.sameElements(
        PredictionSchema.PREDICTION_COLUMNS
      )
    )

    require(
      rejected.columns.sameElements(
        PredictionSchema.REJECTED_COLUMNS
      )
    )

    println(s"Published events: ${published.size}")

    println(s"Prediction records: ${predictionRows.length}")

    println(s"Rejected records: ${rejectedRows.length}")

    println("Event conservation: SUCCESS")

    println("Prediction identifiers: SUCCESS")

    println("Rejection reasons: SUCCESS")

    println("Kafka offset verification: SUCCESS")

    println("Decision Tree inference: SUCCESS")

    println("Duplicate records: 0")

    println("========== PREDICTIONS ==========")

    predictions.select(

      "event_id",
      "prediction",
      "predicted_class",
      "attack_probability",
      "model_name",
      "latency_ms"

    ).orderBy("event_id").show(false)

    println("========== REJECTED EVENTS ==========")

    rejected.select(

      "kafka_partition",
      "kafka_offset",
      "rejection_reason"

    ).orderBy("kafka_offset").show(false)
  }

  // ====================================
  // MAIN INTEGRATION TEST
  // ====================================

  def main(args: Array[String]): Unit = {

    val modelPath = args.headOption.getOrElse(
      ModelContract.BEST_MODEL_PATH
    )

    val bootstrapServers =
      ProjectConfig.KAFKA_BOOTSTRAP_SERVERS

    val runId =
      UUID.randomUUID().toString

    val topic =
      s"ids-e2e-test-$runId"

    val hdfsBasePath =
      s"${ProjectConfig.HDFS_BASE_PATH}/e2e-tests/$runId"

    val spark = SparkSession.builder()

      .appName("IDS - End-to-End Integration Test")

      .master(ProjectConfig.SPARK_MASTER)

      .config("spark.sql.shuffle.partitions", "4")

      .config("spark.sql.session.timeZone", "UTC")

      .config("spark.sql.adaptive.enabled", "false")

      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val metrics = new StreamingMetrics()

    spark.streams.addListener(metrics)

    val start = System.nanoTime()

    try {

      println("====================================")

      println("IDS - END-TO-END INTEGRATION TEST")

      println("====================================")

      println(s"Run ID: $runId")

      println(s"Kafka topic: $topic")

      println(s"HDFS test root: $hdfsBasePath")

      // Generate five valid events from Validation.

      val validEvents = buildValidEvents(spark)

      // ====================================
      // FIRST TEST BATCH
      // ====================================

      val firstRejected = Seq(

        TestMessage(

          "malformed",

          """{"event_id":"broken","flow_duration":""",

          None,

          Some("MALFORMED_JSON")
        ),

        TestMessage(

          "incomplete",

          "{}",

          None,

          Some("MISSING_METADATA:schema_version")
        ),

        TestMessage(

          "null-message",

          null,

          None,

          Some("EMPTY_MESSAGE")
        )
      )

      // ====================================
      // SECOND TEST BATCH
      // ====================================

      val invalidPortJson =
        validEvents.head.rawMessage.replace(
          "\"source_port\":12345",
          "\"source_port\":70000"
        )

      require(
        invalidPortJson != validEvents.head.rawMessage
      )

      val invalidVersionJson =
        validEvents.head.rawMessage.replace(
          "\"schema_version\":\"1.0\"",
          "\"schema_version\":\"2.0\""
        )

      require(
        invalidVersionJson != validEvents.head.rawMessage
      )

      val secondRejected = Seq(

        TestMessage(

          "invalid-port",

          invalidPortJson,

          None,

          Some("INVALID_SOURCE_PORT")
        ),

        TestMessage(

          "invalid-version",

          invalidVersionJson,

          None,

          Some("UNSUPPORTED_SCHEMA_VERSION")
        )
      )

      createTopic(
        bootstrapServers,
        topic
      )

      // ====================================
      // PHASE 1: INITIAL EXECUTION
      // ====================================

      println("========== PHASE 1 ==========")

      val firstPublished = publish(

        bootstrapServers,

        topic,

        validEvents.take(3) ++ firstRejected
      )

      require(firstPublished.size == 6)

      val firstQueryIds = runPipeline(

        spark,

        modelPath,

        bootstrapServers,

        topic,

        hdfsBasePath
      )

      verifyResults(

        spark,

        hdfsBasePath,

        firstPublished
      )

      println("INITIAL END-TO-END EXECUTION: SUCCESS")

      // ====================================
      // PHASE 2: CHECKPOINT RECOVERY
      // ====================================

      println("========== PHASE 2 ==========")

      val secondPublished = publish(

        bootstrapServers,

        topic,

        validEvents.drop(3) ++ secondRejected
      )

      require(secondPublished.size == 4)

      val secondQueryIds = runPipeline(

        spark,

        modelPath,

        bootstrapServers,

        topic,

        hdfsBasePath
      )

      require(
        firstQueryIds == secondQueryIds,
        "Streaming query checkpoint identity mismatch"
      )

      println("Checkpoint identity verification: SUCCESS")

      val allPublished =
        firstPublished ++ secondPublished

      verifyResults(

        spark,

        hdfsBasePath,

        allPublished
      )

      println("CHECKPOINT RECOVERY: SUCCESS")

      // ====================================
      // PERFORMANCE METRICS
      // ====================================

      println("========== STREAMING METRICS ==========")

      val expectedQueryIds = Set(
        firstQueryIds._1.toString,
        firstQueryIds._2.toString
      )

      val expectedMessages = allPublished.size.toLong

      def capturedBatches = metrics.snapshot()
        .filter(b => expectedQueryIds.contains(b.queryId))
        .filter(_.inputRows > 0L)

      val deadline =
        System.nanoTime() + 15000000000L

      // Wait for asynchronous listener events

      while (
        !expectedQueryIds.forall { id =>
          capturedBatches
            .filter(_.queryId == id)
            .map(_.inputRows)
            .sum >= expectedMessages
        } &&
          System.nanoTime() < deadline
      ) {
        Thread.sleep(100)
      }

      val batches = capturedBatches

      require(batches.nonEmpty)

      expectedQueryIds.foreach { id =>

        require(
          batches
            .filter(_.queryId == id)
            .map(_.inputRows)
            .sum == expectedMessages,
          s"Unexpected input count for query $id"
        )
      }

      import spark.implicits._

      val batchMetrics = batches.toDF()

      batchMetrics
        .drop("progressJson")
        .orderBy("timestamp", "queryName", "batchId")
        .show(false)

      // Read persisted predictions

      val benchmarkPredictions = spark.read.parquet(
        s"$hdfsBasePath/predictions"
      )

      val latencySummary = LatencyBenchmark.summarize(
        benchmarkPredictions
      )

      println("========== LATENCY BENCHMARK ==========")

      latencySummary.show(false)

      // Export isolated integration-test results

      val benchmarkPath =
        s"${ProjectConfig.BENCHMARK_OUTPUT_PATH}/integration/$runId"

      batchMetrics
        .drop("progressJson")
        .coalesce(1)
        .write
        .mode("errorifexists")
        .option("header", "true")
        .csv(s"$benchmarkPath/micro_batches")

      batchMetrics
        .select("progressJson")
        .coalesce(1)
        .write
        .mode("errorifexists")
        .text(s"$benchmarkPath/raw_progress")

      latencySummary
        .coalesce(1)
        .write
        .mode("errorifexists")
        .option("header", "true")
        .csv(s"$benchmarkPath/latency_summary")

      println(s"Benchmark output: $benchmarkPath")
      println("Metrics integration: SUCCESS")
      println("Benchmark export: SUCCESS")

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")

      println("Total Kafka messages: 10")

      println("Valid predictions: 5")

      println("Rejected events: 5")

      println("Lost events: 0")

      println("Duplicate events: 0")

      println("Model: Decision Tree")

      println(s"Kafka topic: $topic")

      println(s"HDFS output: $hdfsBasePath")

      println(f"Execution time: $elapsed%.2f seconds")

      println("ALL IDS INTEGRATION TESTS PASSED")

      println("====================================")

    } finally {

      spark.streams.active.foreach(_.stop())

      spark.streams.removeListener(metrics)

      spark.stop()
    }
  }
}