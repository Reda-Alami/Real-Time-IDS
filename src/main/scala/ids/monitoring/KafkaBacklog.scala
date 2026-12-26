package ids.monitoring

import com.fasterxml.jackson.databind.{
  JsonNode,
  ObjectMapper
}

import scala.collection.JavaConverters._
import scala.util.Try

object KafkaBacklog {

  private val mapper = new ObjectMapper()

  private def offsets(
                       node: JsonNode
                     ): Map[(String, String), Long] = {

    require(node != null && node.isObject)

    node.fields().asScala.flatMap { topic =>

      require(topic.getValue.isObject)

      topic.getValue.fields().asScala.map {
        partition =>

          val offset = partition.getValue

          require(
            offset.isIntegralNumber &&
              offset.canConvertToLong &&
              offset.asLong() >= 0L
          )

          (
            (topic.getKey, partition.getKey),
            offset.asLong()
          )
      }
    }.toMap
  }

  def compute(progressJson: String): Option[Long] = {

    Try {

      val progress =
        mapper.readTree(progressJson)

      val sources = progress.path("sources")

      require(sources.isArray)

      val kafkaSources =
        sources.elements().asScala.filter { source =>

          source.path("description")
            .asText()
            .startsWith("Kafka")

        }.toVector

      require(kafkaSources.size == 1)

      val source = kafkaSources.head

      val end =
        offsets(source.get("endOffset"))

      val latest =
        offsets(source.get("latestOffset"))

      require(end.nonEmpty)

      require(end.keySet == latest.keySet)

      val differences = end.map {

        case (partition, processedOffset) =>

          val remaining =
            latest(partition) - processedOffset

          require(remaining >= 0L)

          remaining
      }

      differences.foldLeft(0L) {
        (total, remaining) =>

          Math.addExact(total, remaining)
      }

    }.toOption
  }
}