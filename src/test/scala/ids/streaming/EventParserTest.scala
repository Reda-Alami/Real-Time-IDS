package ids.streaming

import ids.common.EventSchema
import ids.config.ProjectConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object EventParserTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Event Parser Test")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    try {

      println("====================================")
      println("IDS - EVENT PARSER TEST")
      println("====================================")

      // 1. Build a complete synthetic network event.

      val metadata =
        """
          |"schema_version":"1.0",
          |"event_id":"evt-001",
          |"flow_id":"test-flow-001",
          |"source_ip":"192.168.1.10",
          |"destination_ip":"192.168.1.20",
          |"source_port":12345,
          |"destination_port":443,
          |"protocol":6,
          |"timestamp_raw":"7/7/2017 10:00",
          |"published_at":"2026-12-23T00:00:00Z"
          |""".stripMargin.trim

      val features = EventSchema.FEATURE_FIELDS
        .map { field =>

          s""""${field.name}":1.0"""
        }
        .mkString(",")

      val validJson =
        s"{$metadata,$features}"

      // 2. Test nullable features.

      val nullableFeatures = EventSchema.FEATURE_FIELDS
        .map { field =>

          if (EventSchema.NULLABLE_FEATURES.contains(field.name)) {

            s""""${field.name}":null"""

          } else {

            s""""${field.name}":1.0"""
          }
        }
        .mkString(",")

      val nullableJson =
        s"{$metadata,$nullableFeatures}"

      // 3. Test malformed JSON and incorrect data types.

      val malformedJson =
        """{"event_id":"broken","flow_duration":"""

      val invalidTypeJson = validJson.replace(
        "\"source_port\":12345",
        "\"source_port\":\"invalid\""
      )

      // 4. Include a syntactically valid but incomplete event.

      val incompleteJson = "{}"

      // 5. Test unexpected ground-truth fields.

      val labelledJson =
        s"""{$metadata,$features,"label":"ATTACK","binary_label":1.0}"""

      // 6. Simulate the output of KafkaEventSource.

      val events = Seq(

        ("valid", validJson, 0L),

        ("nullable", nullableJson, 1L),

        ("malformed", malformedJson, 2L),

        ("empty", "", 3L),

        ("null", null: String, 4L),

        ("invalid_type", invalidTypeJson, 5L),

        ("incomplete", incompleteJson, 6L),

        ("array", "[]", 7L),

        ("labelled", labelledJson, 8L)

      ).toDF(
          "kafka_key",
          "raw_message",
          "kafka_offset"
        )
        .withColumn(
          "kafka_topic",
          lit("ids-parser-test")
        )
        .withColumn(
          "kafka_partition",
          lit(0)
        )
        .withColumn(
          "kafka_timestamp",
          to_timestamp(lit("2026-12-23 00:00:00"))
        )

      // 7. Parse the events.

      val parsed = EventParser.parse(events)

      println("========== PARSED SCHEMA ==========")

      parsed.printSchema()

      println("========== PARSING RESULTS ==========")

      parsed.select(
          "kafka_key",
          "kafka_offset",
          "event_id",
          "flow_duration",
          "parse_error"
        ).orderBy("kafka_offset")
        .show(false)

      val rows = parsed.collect()
        .map(row => row.getAs[String]("kafka_key") -> row)
        .toMap

      // 8. Verify record preservation.

      require(rows.size == 9)

      println("Record preservation: SUCCESS")

      // 9. Verify schema.

      require(
        parsed.columns.length ==
          EventParser.KAFKA_COLUMNS.length +
            EventSchema.SCHEMA.length + 1
      )

      EventSchema.SCHEMA.fields.foreach { field =>

        require(
          parsed.schema(field.name).dataType ==
            field.dataType,
          s"Invalid type for ${field.name}"
        )
      }

      println("Schema compatibility: SUCCESS")

      // 10. Valid event.

      require(
        rows("valid").getAs[String]("parse_error") == null
      )

      require(
        rows("valid").getAs[String]("event_id") == "evt-001"
      )

      require(
        rows("valid").getAs[Double]("flow_duration") == 1.0
      )

      require(
        rows("valid").getAs[Int]("source_port") == 12345
      )

      require(
        rows("valid").getAs[java.sql.Timestamp]("published_at") != null
      )

      println("Valid JSON parsing: SUCCESS")

      // 11. Nullable features.

      require(
        rows("nullable").getAs[String]("parse_error") == null
      )

      EventSchema.NULLABLE_FEATURES.foreach { name =>

        val row = rows("nullable")

        require(
          row.isNullAt(row.fieldIndex(name))
        )
      }

      println("Nullable feature preservation: SUCCESS")

      // 12. Malformed JSON.

      require(
        rows("malformed").getAs[String]("parse_error") ==
          "MALFORMED_JSON"
      )

      println("Malformed JSON detection: SUCCESS")

      // 13. Empty and null messages.

      require(
        rows("empty").getAs[String]("parse_error") ==
          "EMPTY_MESSAGE"
      )

      require(
        rows("null").getAs[String]("parse_error") ==
          "EMPTY_MESSAGE"
      )

      println("Empty message detection: SUCCESS")

      // 14. Invalid field type.

      require(
        rows("invalid_type").getAs[String]("parse_error") ==
          "MALFORMED_JSON"
      )

      println("Invalid field type detection: SUCCESS")

      // 15. Incomplete JSON is handled by EventValidator.

      require(
        rows("incomplete").getAs[String]("parse_error") == null
      )

      require(
        rows("incomplete").getAs[String]("event_id") == null
      )

      println("Incomplete event preservation: SUCCESS")

      // 16. Reject non-object JSON.

      require(
        rows("array").getAs[String]("parse_error") ==
          "INVALID_JSON_OBJECT"
      )

      println("Invalid JSON object detection: SUCCESS")

      // 17. Ground-truth leakage prevention.

      require(
        !parsed.columns.contains("label") &&
          !parsed.columns.contains("binary_label")
      )

      require(
        rows("labelled").getAs[String]("parse_error") == null
      )

      println("Ground-truth exclusion: SUCCESS")

      // 18. Kafka metadata preservation.

      require(
        rows("valid").getAs[Long]("kafka_offset") == 0L
      )

      require(
        rows("valid").getAs[String]("kafka_topic") ==
          "ids-parser-test"
      )

      require(
        rows("valid").getAs[Int]("kafka_partition") == 0
      )

      require(
        rows("valid").getAs[java.sql.Timestamp](
          "kafka_timestamp"
        ) != null
      )

      require(
        rows("malformed").getAs[String]("raw_message") ==
          malformedJson
      )

      println("Kafka metadata preservation: SUCCESS")

      println("====================================")
      println("ALL EVENT PARSER TESTS PASSED")
      println("====================================")

    } finally {

      spark.stop()

    }
  }
}