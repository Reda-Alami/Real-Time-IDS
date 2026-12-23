package ids.streaming

import ids.common.EventSchema

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object EventParser {

  val CORRUPT_RECORD = "_corrupt_record"

  val PARSE_ERROR = "parse_error"

  val KAFKA_COLUMNS: Array[String] = Array(
    "kafka_key",
    "raw_message",
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp"
  )

  // Extend the shared event schema to capture malformed JSON.

  val PARSING_SCHEMA: StructType = StructType(
    EventSchema.SCHEMA.fields :+
      StructField(
        CORRUPT_RECORD,
        StringType,
        nullable = true
      )
  )

  private val JSON_OPTIONS = Map(
    "mode" -> "PERMISSIVE",
    "columnNameOfCorruptRecord" -> CORRUPT_RECORD,
    "allowSingleQuotes" -> "false",
    "allowUnquotedFieldNames" -> "false",
    "timeZone" -> "UTC"
  )

  def parse(events: DataFrame): DataFrame = {

    val missingColumns =
      KAFKA_COLUMNS.filterNot(events.columns.contains)

    require(
      missingColumns.isEmpty,
      s"Missing Kafka columns: ${missingColumns.mkString(", ")}"
    )

    require(
      events.schema("raw_message").dataType == StringType,
      "raw_message must be a string"
    )

    println("====================================")
    println("IDS - EVENT PARSER")
    println("====================================")

    println(s"Event schema version: ${EventSchema.SCHEMA_VERSION}")

    println(s"Expected event fields: ${EventSchema.SCHEMA.length}")

    println("JSON parsing mode: PERMISSIVE")

    val parsed = events
      .withColumn(
        "_parsed_event",
        from_json(
          col("raw_message"),
          PARSING_SCHEMA,
          JSON_OPTIONS
        )
      )
      .withColumn(
        PARSE_ERROR,

        when(
          col("raw_message").isNull ||
            col("raw_message").rlike("^\\s*$"),

          lit("EMPTY_MESSAGE")
        )
          .when(
            !col("raw_message").rlike("^\\s*\\{"),

            lit("INVALID_JSON_OBJECT")
          )
          .when(
            col("_parsed_event").isNull ||
              col(s"_parsed_event.$CORRUPT_RECORD").isNotNull,

            lit("MALFORMED_JSON")
          )
          .otherwise(
            lit(null).cast(StringType)
          )
      )

    // Flatten the parsed event while retaining Kafka metadata.

    val eventColumns = EventSchema.SCHEMA.fieldNames.map {
      name =>

        col(s"_parsed_event.$name").as(name)
    }

    val output = parsed.select(
      (
        KAFKA_COLUMNS.map(name => col(name)) ++
          eventColumns ++
          Array(col(PARSE_ERROR))
        ): _*
    )

    require(
      !output.columns.contains("label") &&
        !output.columns.contains("binary_label"),
      "Ground-truth leakage detected"
    )

    require(
      output.isStreaming == events.isStreaming,
      "Input execution mode was not preserved"
    )

    println(s"Output columns: ${output.columns.length}")

    println("Event parser configured: SUCCESS")

    output
  }
}