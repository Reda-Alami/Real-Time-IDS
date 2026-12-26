
package ids.streaming

import ids.config.ProjectConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

object KafkaEventSourceTest {

  def main(args: Array[String]): Unit = {

    require(
      args.nonEmpty,
      "A dedicated Kafka test topic is required"
    )

    val topic = args.head

    val spark = SparkSession.builder()
      .appName("IDS - Kafka Event Source Test")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val events = KafkaEventSource.read(
        spark = spark,
        topic = topic,
        startingOffsets = "earliest"
      )

      require(events.isStreaming)

      println("========== KAFKA SOURCE SCHEMA ==========")

      events.printSchema()

      val query = events.writeStream
        .format("memory")
        .queryName("ids_source_smoke_test")
        .outputMode("append")
        .trigger(Trigger.AvailableNow())
        .start()

      try {

        require(
          query.awaitTermination(120000L),
          "Kafka source test timed out"
        )

        val received = spark.table(
          "ids_source_smoke_test"
        )

        println("========== RECEIVED MESSAGES ==========")

        received.orderBy(
          "kafka_partition",
          "kafka_offset"
        ).show(false)

        val rows = received.collect()

        require(
          rows.length == 2,
          s"Expected 2 messages, received ${rows.length}"
        )

        val eventIds = received
          .select(
            get_json_object(
              col("raw_message"),
              "$.event_id"
            ).as("event_id")
          )
          .collect()
          .map(_.getString(0))
          .toSet

        require(
          eventIds == Set(
            "source-test-001",
            "source-test-002"
          ),
          "Unexpected event identifiers"
        )

        require(
          received
            .select(
              "kafka_partition",
              "kafka_offset"
            )
            .distinct()
            .count() == 2L,
          "Duplicate Kafka offsets detected"
        )

        require(
          received
            .filter(
              col("kafka_timestamp").isNull
            )
            .count() == 0L,
          "Missing Kafka timestamps"
        )

        require(
          received
            .filter(
              col("kafka_topic") =!= topic
            )
            .count() == 0L,
          "Unexpected source topic"
        )

        println("====================================")
        println("Messages received: 2")
        println("Message content verification: SUCCESS")
        println("Kafka offsets verification: SUCCESS")
        println("Kafka timestamps verification: SUCCESS")
        println("ALL KAFKA EVENT SOURCE TESTS PASSED")
        println("====================================")

      } finally {

        if (query.isActive) {
          query.stop()
        }
      }

    } finally {

      spark.stop()
    }
  }
}
