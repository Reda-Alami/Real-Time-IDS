package ids.streaming

import ids.common.{EventSchema, PredictionSchema}

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object EventValidator {

  val REJECTION_REASON = "rejection_reason"

  // Detect undefined or non-finite numerical values.

  private def invalidNumeric(value: Column): Column = {

    value.isNull ||
      isnan(value) ||
      value === lit(Double.PositiveInfinity) ||
      value === lit(Double.NegativeInfinity)
  }

  // Validate the parser output schema.

  private def validateSchema(events: DataFrame): Unit = {

    val requiredColumns =
      EventSchema.SCHEMA.fieldNames ++
        EventParser.KAFKA_COLUMNS ++
        Array(EventParser.PARSE_ERROR)

    val missingColumns =
      requiredColumns.filterNot(events.columns.contains)

    require(
      missingColumns.isEmpty,
      s"Missing columns: ${missingColumns.mkString(", ")}"
    )

    EventSchema.SCHEMA.fields.foreach { field =>

      require(
        events.schema(field.name).dataType == field.dataType,
        s"Invalid data type for ${field.name}"
      )
    }

    require(
      events.schema("kafka_partition").dataType == IntegerType
    )

    require(
      events.schema("kafka_offset").dataType == LongType
    )

    require(
      events.schema("kafka_timestamp").dataType == TimestampType
    )
  }

  def validate(events: DataFrame): DataFrame = {

    validateSchema(events)

    println("====================================")
    println("IDS - EVENT VALIDATOR")
    println("====================================")

    println(
      s"Required metadata: ${EventSchema.REQUIRED_METADATA.length}"
    )

    println(
      s"Required features: ${EventSchema.REQUIRED_FEATURES.length}"
    )

    println(
      s"Nullable features: ${EventSchema.NULLABLE_FEATURES.length}"
    )

    // ====================================
    // 1. NORMALIZE IMPUTABLE FEATURES
    // ====================================

    val normalizedColumns = events.columns.map { name =>

      if (EventSchema.NULLABLE_FEATURES.contains(name)) {

        when(
          invalidNumeric(col(name)),
          lit(null).cast(DoubleType)
        )
          .otherwise(col(name))
          .as(name)

      } else {

        col(name)
      }
    }

    val normalized =
      events.select(normalizedColumns: _*)

    // ====================================
    // 2. REQUIRED METADATA VALIDATION
    // ====================================

    val metadataErrors =
      EventSchema.REQUIRED_METADATA.map { name =>

        val invalidCondition =
          if (EventSchema.SCHEMA(name).dataType == StringType) {

            col(name).isNull ||
              col(name).rlike("^\\s*$")

          } else {

            col(name).isNull
          }

        when(
          invalidCondition,
          lit(s"MISSING_METADATA:$name")
        )
      }

    // ====================================
    // 3. SCHEMA VERSION VALIDATION
    // ====================================

    val schemaVersionError = when(

      col("schema_version") =!= EventSchema.SCHEMA_VERSION,

      lit("UNSUPPORTED_SCHEMA_VERSION")
    )

    // ====================================
    // 4. NETWORK METADATA VALIDATION
    // ====================================

    val sourcePortError = when(

      !col("source_port").between(0, 65535),

      lit("INVALID_SOURCE_PORT")
    )

    val destinationPortError = when(

      !col("destination_port").between(0, 65535),

      lit("INVALID_DESTINATION_PORT")
    )

    val protocolError = when(

      !col("protocol").between(0, 255),

      lit("INVALID_PROTOCOL")
    )

    val kafkaTimestampError = when(

      col("kafka_timestamp").isNull,

      lit("MISSING_KAFKA_TIMESTAMP")
    )

    // ====================================
    // 5. REQUIRED FEATURES VALIDATION
    // ====================================

    val numericalErrors =
      EventSchema.REQUIRED_FEATURES.map { name =>

        when(
          invalidNumeric(col(name)),
          lit(s"INVALID_NUMERIC:$name")
        )
      }

    // ====================================
    // 6. ASSIGN REJECTION REASON
    // ====================================

    // coalesce selects the first detected error.

    val validationErrors: Array[Column] = (
      Array(col(EventParser.PARSE_ERROR)) ++
        metadataErrors ++
        Array(
          schemaVersionError,
          sourcePortError,
          destinationPortError,
          protocolError,
          kafkaTimestampError
        ) ++
        numericalErrors
      )

    numericalErrors

    val validated = normalized.withColumn(

      REJECTION_REASON,

      coalesce(validationErrors: _*)
    )

    println("Event validation configured: SUCCESS")

    validated
  }

  // ====================================
  // 7. VALID EVENTS
  // ====================================

  def validRecords(validated: DataFrame): DataFrame = {

    validated
      .filter(col(REJECTION_REASON).isNull)
      .drop(
        REJECTION_REASON,
        EventParser.PARSE_ERROR,
        "raw_message"
      )
  }

  // ====================================
  // 8. REJECTED EVENTS
  // ====================================

  def rejectedRecords(validated: DataFrame): DataFrame = {

    validated
      .filter(col(REJECTION_REASON).isNotNull)
      .withColumn(
        "rejected_at",
        current_timestamp()
      )
      .select(
        PredictionSchema.REJECTED_COLUMNS.map(
          name => col(name)
        ): _*
      )
  }
}