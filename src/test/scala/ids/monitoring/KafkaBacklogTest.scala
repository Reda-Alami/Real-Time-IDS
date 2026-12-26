package ids.monitoring

object KafkaBacklogTest {

  def main(args: Array[String]): Unit = {

    println("====================================")
    println("IDS - KAFKA BACKLOG TEST")
    println("====================================")

    val zeroBacklog =
      """
        |{
        |  "sources": [{
        |    "description": "KafkaV2[Subscribe[network-events]]",
        |    "endOffset": {
        |      "network-events": {
        |        "0": 8,
        |        "1": 19,
        |        "2": 4
        |      }
        |    },
        |    "latestOffset": {
        |      "network-events": {
        |        "0": 8,
        |        "1": 19,
        |        "2": 4
        |      }
        |    }
        |  }]
        |}
        |""".stripMargin

    require(
      KafkaBacklog.compute(zeroBacklog)
        .contains(0L)
    )

    println("Zero backlog verification: SUCCESS")

    val positiveBacklog =
      """
        |{
        |  "sources": [{
        |    "description": "KafkaV2[Subscribe[network-events]]",
        |    "endOffset": {
        |      "network-events": {
        |        "0": 100,
        |        "1": 140,
        |        "2": 130
        |      }
        |    },
        |    "latestOffset": {
        |      "network-events": {
        |        "0": 120,
        |        "1": 150,
        |        "2": 130
        |      }
        |    }
        |  }]
        |}
        |""".stripMargin

    require(
      KafkaBacklog.compute(positiveBacklog)
        .contains(30L)
    )

    println("Positive backlog verification: SUCCESS")

    require(
      KafkaBacklog.compute("{}").isEmpty
    )

    println("Missing offsets verification: SUCCESS")

    require(
      KafkaBacklog.compute("invalid-json").isEmpty
    )

    println("Invalid JSON verification: SUCCESS")

    val negativeBacklog =
      positiveBacklog.replace(
        "\"0\": 120",
        "\"0\": 90"
      )

    require(
      KafkaBacklog.compute(negativeBacklog).isEmpty
    )

    println("Negative backlog rejection: SUCCESS")

    val missingPartition =
      positiveBacklog.replace(
        "\"2\": 130",
        "\"3\": 130"
      ).replaceFirst(
        "\"3\": 130",
        "\"2\": 130"
      )

    require(
      KafkaBacklog.compute(missingPartition).isEmpty
    )

    println("Partition mismatch verification: SUCCESS")

    println("====================================")
    println("ALL KAFKA BACKLOG TESTS PASSED")
    println("====================================")
  }
}