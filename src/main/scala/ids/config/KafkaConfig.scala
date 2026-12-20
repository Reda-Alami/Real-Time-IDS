package ids.config

import java.util.Properties
import org.apache.kafka.clients.producer.ProducerConfig

object KafkaConfig {

  val BOOTSTRAP_SERVERS: String =
    ProjectConfig.KAFKA_BOOTSTRAP_SERVERS

  val INPUT_TOPIC: String =
    ProjectConfig.NETWORK_EVENTS_TOPIC

  val ALERT_TOPIC: String =
    ProjectConfig.INTRUSION_ALERTS_TOPIC

  val PARTITIONS: Int =
    ProjectConfig.KAFKA_PARTITIONS

  val REPLICATION_FACTOR: Int =
    ProjectConfig.KAFKA_REPLICATION_FACTOR

  def producerProperties(): Properties = {

    val properties = new Properties()

    properties.put(
      ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
      BOOTSTRAP_SERVERS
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

    properties.put(
      ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
      "true"
    )

    properties
  }

  def streamingOptions(
                        topic: String = INPUT_TOPIC,
                        startingOffsets: String = "earliest"
                      ): Map[String, String] = {

    Map(
      "kafka.bootstrap.servers" -> BOOTSTRAP_SERVERS,

      "subscribe" -> topic,

      "startingOffsets" -> startingOffsets,

      "failOnDataLoss" -> "true",

      "maxOffsetsPerTrigger" ->
        ProjectConfig.MAX_OFFSETS_PER_TRIGGER.toString
    )
  }
}