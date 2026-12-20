package ids

import ids.config.{ProjectConfig, SparkConfig}

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.functions.vector_to_array

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger

import org.apache.kafka.clients.producer.{
  KafkaProducer,
  ProducerRecord,
  ProducerConfig
}

import java.util.{Properties, UUID}

object IntegrationTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkConfig.createSession(
      "IDS Integration Test"
    )

    import spark.implicits._

    val topic = "ids-smoke-test"

    val runId = UUID.randomUUID().toString

    val basePath =
      s"${ProjectConfig.HDFS_BASE_PATH}/integration-tests/$runId"

    val outputPath = s"$basePath/predictions"

    val checkpointPath = s"$basePath/checkpoint"

    try {

      println("\n====================================")
      println("IDS - END-TO-END INTEGRATION TEST")
      println("====================================")

      // 1. Synthetic training dataset

      val trainingDF = Seq(
        (1000.0, 10.0, 5.0, 0.0),
        (1500.0, 15.0, 8.0, 0.0),
        (2000.0, 20.0, 10.0, 0.0),
        (2500.0, 25.0, 12.0, 0.0),
        (100.0, 500.0, 450.0, 1.0),
        (150.0, 600.0, 550.0, 1.0),
        (200.0, 700.0, 650.0, 1.0),
        (250.0, 800.0, 750.0, 1.0)
      ).toDF(
        "flow_duration",
        "total_fwd_packets",
        "total_backward_packets",
        "binary_label"
      )

      val assembler = new VectorAssembler()
        .setInputCols(Array(
          "flow_duration",
          "total_fwd_packets",
          "total_backward_packets"
        ))
        .setOutputCol("features")

      val classifier = new LogisticRegression()
        .setLabelCol("binary_label")
        .setFeaturesCol("features")
        .setMaxIter(10)
        .setRegParam(0.01)

      val pipeline = new Pipeline()
        .setStages(Array(assembler, classifier))

      val model = pipeline.fit(trainingDF)

      println("1. MLlib model training: SUCCESS")

      // 2. Kafka Producer

      val properties = new Properties()

      properties.put(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
        ProjectConfig.KAFKA_BOOTSTRAP_SERVERS
      )

      properties.put(
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
        "org.apache.kafka.common.serialization.StringSerializer"
      )

      properties.put(
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
        "org.apache.kafka.common.serialization.StringSerializer"
      )

      properties.put(
        ProducerConfig.ACKS_CONFIG,
        "all"
      )

      val producer =
        new KafkaProducer[String, String](properties)

      val events = Seq(
        ("test-001", 1200.0, 12.0, 6.0),
        ("test-002", 2200.0, 22.0, 11.0),
        ("test-003", 120.0, 550.0, 500.0),
        ("test-004", 180.0, 750.0, 700.0)
      )

      try {

        events.foreach {

          case (id, duration, fwd, bwd) =>

            val json =
              s"""{
                 |"run_id":"$runId",
                 |"event_id":"$id",
                 |"flow_duration":$duration,
                 |"total_fwd_packets":$fwd,
                 |"total_backward_packets":$bwd
                 |}""".stripMargin
                .replace("\n", "")

            producer.send(
              new ProducerRecord[String, String](
                topic,
                id,
                json
              )
            ).get()

            println(s"Published: $id")
        }

        producer.flush()

      } finally {

        producer.close()
      }

      println("2. Kafka Producer: SUCCESS")

      // 3. Kafka streaming source

      val kafkaDF = spark.readStream

        .format("kafka")

        .option(
          "kafka.bootstrap.servers",
          ProjectConfig.KAFKA_BOOTSTRAP_SERVERS
        )

        .option("subscribe", topic)

        .option("startingOffsets", "earliest")

        .load()

      println("3. Kafka Streaming Source: SUCCESS")

      // 4. JSON deserialization

      val eventSchema = new StructType()

        .add("run_id", StringType)
        .add("event_id", StringType)
        .add("flow_duration", DoubleType)
        .add("total_fwd_packets", DoubleType)
        .add("total_backward_packets", DoubleType)

      val parsedDF = kafkaDF

        .select(
          from_json(
            col("value").cast("string"),
            eventSchema
          ).alias("event"),

          col("timestamp").alias("kafka_timestamp")
        )

        .select("event.*", "kafka_timestamp")

        .filter(col("run_id") === runId)

      println("4. JSON Streaming Schema: SUCCESS")

      // 5. Streaming inference

      val predictions = model.transform(parsedDF)

        .withColumn(
          "predicted_class",

          when(
            col("prediction") === 1.0,
            "ATTACK"
          ).otherwise("BENIGN")
        )

        .withColumn(
          "attack_probability",
          vector_to_array(col("probability")).getItem(1)
        )

        .select(
          "run_id",
          "event_id",
          "kafka_timestamp",
          "prediction",
          "predicted_class",
          "attack_probability"
        )

      // 6. HDFS streaming sink

      val query = predictions.writeStream

        .format("parquet")

        .outputMode("append")

        .option("path", outputPath)

        .option("checkpointLocation", checkpointPath)

        .trigger(Trigger.AvailableNow())

        .start()

      query.awaitTermination()

      println("5. Streaming inference: SUCCESS")

      println("6. HDFS persistence: SUCCESS")

      // 7. Read results from HDFS

      val results = spark.read.parquet(outputPath)

      println("\n========== PREDICTIONS ==========")

      results.orderBy("event_id").show(false)

      println("\n========== CLASS DISTRIBUTION ==========")

      results.groupBy("predicted_class")
        .count()
        .show(false)

      val total = results.count()

      val benign = results
        .filter(col("predicted_class") === "BENIGN")
        .count()

      val attacks = results
        .filter(col("predicted_class") === "ATTACK")
        .count()

      val expectedDF = Seq(
        ("test-001", "BENIGN"),
        ("test-002", "BENIGN"),
        ("test-003", "ATTACK"),
        ("test-004", "ATTACK")
      ).toDF("event_id", "predicted_class")

      val actualDF = results.select(
        "event_id",
        "predicted_class"
      )

      require(total == 4, "Expected 4 predictions")

      require(benign == 2, "Expected 2 normal events")

      require(attacks == 2, "Expected 2 suspicious events")

      require(
        actualDF.exceptAll(expectedDF).isEmpty &&
          expectedDF.exceptAll(actualDF).isEmpty,
        "Unexpected event classifications"
      )

      println(s"Total events: $total")

      println(s"Normal events: $benign")

      println(s"Suspicious events: $attacks")

      println(s"HDFS output: $outputPath")

      println(s"Checkpoint: $checkpointPath")

      println("\n====================================")
      println("ALL INTEGRATION TESTS PASSED")
      println("====================================")

    } finally {

      spark.stop()
    }
  }
}