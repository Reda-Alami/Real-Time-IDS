
package ids.streaming

import ids.config.ProjectConfig

import org.apache.spark.sql.{DataFrame, SparkSession}

object KafkaEventSource {

  def read(
            spark: SparkSession,
            bootstrapServers: String =
            ProjectConfig.KAFKA_BOOTSTRAP_SERVERS,
            topic: String =
            ProjectConfig.NETWORK_EVENTS_TOPIC,
            startingOffsets: String = "earliest",
            maxOffsetsPerTrigger: Long =
            ProjectConfig.MAX_OFFSETS_PER_TRIGGER
          ): DataFrame = {

    require(
      bootstrapServers.trim.nonEmpty,
      "Kafka bootstrap servers are required"
    )

    require(
      topic.trim.nonEmpty,
      "Kafka topic is required"
    )

    require(
      Set("earliest", "latest").contains(startingOffsets),
      "Starting offsets must be earliest or latest"
    )

    require(
      maxOffsetsPerTrigger > 0,
      "Maximum offsets per trigger must be positive"
    )

    println("====================================")
    println("IDS - KAFKA EVENT SOURCE")
    println("====================================")

    println(s"Bootstrap servers: $bootstrapServers")
    println(s"Topic: $topic")
    println(s"Starting offsets: $startingOffsets")
    println(s"Max offsets per trigger: $maxOffsetsPerTrigger")

    val kafkaStream = spark.readStream
      .format("kafka")
      .option(
        "kafka.bootstrap.servers",
        bootstrapServers
      )
      .option("subscribe", topic)
      .option("startingOffsets", startingOffsets)
      .option("maxOffsetsPerTrigger", maxOffsetsPerTrigger)
      .option("failOnDataLoss", "true")
      .load()

    val events = kafkaStream.selectExpr(
      "CAST(key AS STRING) AS kafka_key",
      "CAST(value AS STRING) AS raw_message",
      "topic AS kafka_topic",
      "partition AS kafka_partition",
      "offset AS kafka_offset",
      "timestamp AS kafka_timestamp"
    )

    require(
      events.isStreaming,
      "Expected a streaming DataFrame"
    )

    println("Kafka streaming source configured: SUCCESS")

    events
  }
}
