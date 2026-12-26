package ids.streaming

import ids.common.{EventSchema, PredictionSchema}
import ids.config.ProjectConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object EventValidatorTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Event Validator Test")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    import spark.implicits._

    try {

      println("====================================")
      println("IDS - EVENT VALIDATOR TEST")
      println("====================================")

      // ====================================
      // 1. SYNTHETIC TEST CASES
      // ====================================

      val testCases = Seq(

        "valid",
        "missing_id",
        "blank_ip",
        "invalid_version",
        "invalid_port",
        "invalid_protocol",
        "missing_numeric",
        "nan_required",
        "infinite_required",
        "nullable_features",
        "nonfinite_optional",
        "negative_feature",
        "parse_error",
        "missing_timestamp",
        "missing_kafka_timestamp"
      )

      val cases = testCases.zipWithIndex
        .map {
          case (name, index) =>
            (name, index.toLong)
        }
        .toDF("kafka_key", "kafka_offset")

      // ====================================
      // 2. GENERATE EVENT FIELDS
      // ====================================

      val eventColumns = EventSchema.SCHEMA.fields.map { field =>

        val value = field.name match {

          case "schema_version" =>
            lit(EventSchema.SCHEMA_VERSION)

          case "event_id" =>
            concat(lit("evt-"), col("kafka_key"))

          case "flow_id" =>
            lit("synthetic-flow")

          case "source_ip" =>
            lit("192.168.1.10")

          case "destination_ip" =>
            lit("192.168.1.20")

          case "source_port" =>
            lit(12345)

          case "destination_port" =>
            lit(443)

          case "protocol" =>
            lit(6)

          case "timestamp_raw" =>
            lit("7/7/2017 10:00")

          case "published_at" =>
            to_timestamp(lit("2026-12-23 00:00:00"))

          case _ =>
            lit(1.0)
        }

        value.cast(field.dataType).as(field.name)
      }

      val base = cases
        .select(
          (
            Array(
              col("kafka_key"),
              col("kafka_offset")
            ) ++ eventColumns
            ): _*
        )
        .withColumn(
          "raw_message",
          lit("""{"synthetic":true}""")
        )
        .withColumn(
          "kafka_topic",
          lit("ids-validator-test")
        )
        .withColumn(
          "kafka_partition",
          lit(0)
        )
        .withColumn(
          "kafka_timestamp",
          to_timestamp(lit("2026-12-23 00:00:01"))
        )
        .withColumn(
          "parse_error",
          lit(null).cast(StringType)
        )

      // ====================================
      // 3. INJECT INVALID VALUES
      // ====================================

      val events = base

        .withColumn(
          "event_id",
          when(
            col("kafka_key") === "missing_id",
            lit(null).cast(StringType)
          ).otherwise(col("event_id"))
        )

        .withColumn(
          "source_ip",
          when(
            col("kafka_key") === "blank_ip",
            lit("   ")
          ).otherwise(col("source_ip"))
        )

        .withColumn(
          "schema_version",
          when(
            col("kafka_key") === "invalid_version",
            lit("2.0")
          ).otherwise(col("schema_version"))
        )

        .withColumn(
          "source_port",
          when(
            col("kafka_key") === "invalid_port",
            lit(70000)
          ).otherwise(col("source_port"))
        )

        .withColumn(
          "protocol",
          when(
            col("kafka_key") === "invalid_protocol",
            lit(300)
          ).otherwise(col("protocol"))
        )

        .withColumn(
          "flow_duration",
          when(
            col("kafka_key") === "missing_numeric",
            lit(null).cast(DoubleType)
          )
            .when(
              col("kafka_key") === "nan_required",
              lit(Double.NaN)
            )
            .when(
              col("kafka_key") === "infinite_required",
              lit(Double.PositiveInfinity)
            )
            .otherwise(col("flow_duration"))
        )

        .withColumn(
          "flow_bytes_per_second",
          when(
            col("kafka_key") === "nullable_features",
            lit(null).cast(DoubleType)
          )
            .when(
              col("kafka_key") === "nonfinite_optional",
              lit(Double.NaN)
            )
            .otherwise(col("flow_bytes_per_second"))
        )

        .withColumn(
          "flow_packets_per_second",
          when(
            col("kafka_key") === "nullable_features",
            lit(null).cast(DoubleType)
          )
            .when(
              col("kafka_key") === "nonfinite_optional",
              lit(Double.NegativeInfinity)
            )
            .otherwise(col("flow_packets_per_second"))
        )

        .withColumn(
          "init_win_bytes_forward",
          when(
            col("kafka_key") === "negative_feature",
            lit(-1.0)
          ).otherwise(col("init_win_bytes_forward"))
        )

        .withColumn(
          "parse_error",
          when(
            col("kafka_key") === "parse_error",
            lit("MALFORMED_JSON")
          ).otherwise(col("parse_error"))
        )

        .withColumn(
          "published_at",
          when(
            col("kafka_key") === "missing_timestamp",
            lit(null).cast(TimestampType)
          ).otherwise(col("published_at"))
        )

        .withColumn(
          "kafka_timestamp",
          when(
            col("kafka_key") === "missing_kafka_timestamp",
            lit(null).cast(TimestampType)
          ).otherwise(col("kafka_timestamp"))
        )

      // ====================================
      // 4. VALIDATE EVENTS
      // ====================================

      val validated =
        EventValidator.validate(events)

      println("========== VALIDATION RESULTS ==========")

      validated
        .select(
          "kafka_key",
          "event_id",
          "rejection_reason"
        )
        .orderBy("kafka_offset")
        .show(false)

      val rows = validated.collect()
        .map(
          row => row.getAs[String]("kafka_key") -> row
        )
        .toMap

      // ====================================
      // 5. VERIFY REJECTION REASONS
      // ====================================

      val expectedErrors = Map(

        "missing_id" ->
          "MISSING_METADATA:event_id",

        "blank_ip" ->
          "MISSING_METADATA:source_ip",

        "invalid_version" ->
          "UNSUPPORTED_SCHEMA_VERSION",

        "invalid_port" ->
          "INVALID_SOURCE_PORT",

        "invalid_protocol" ->
          "INVALID_PROTOCOL",

        "missing_numeric" ->
          "INVALID_NUMERIC:flow_duration",

        "nan_required" ->
          "INVALID_NUMERIC:flow_duration",

        "infinite_required" ->
          "INVALID_NUMERIC:flow_duration",

        "parse_error" ->
          "MALFORMED_JSON",

        "missing_timestamp" ->
          "MISSING_METADATA:published_at",

        "missing_kafka_timestamp" ->
          "MISSING_KAFKA_TIMESTAMP"
      )

      expectedErrors.foreach {

        case (name, expectedReason) =>

          val actualReason =
            rows(name).getAs[String]("rejection_reason")

          require(
            actualReason == expectedReason,
            s"$name: expected $expectedReason, found $actualReason"
          )
      }

      println("Rejection reason verification: SUCCESS")

      // ====================================
      // 6. VERIFY VALID EVENTS
      // ====================================

      val validCases = Seq(
        "valid",
        "nullable_features",
        "nonfinite_optional",
        "negative_feature"
      )

      validCases.foreach { name =>

        require(
          rows(name).getAs[String]("rejection_reason") == null,
          s"Unexpected rejection for $name"
        )
      }

      println("Valid event verification: SUCCESS")

      // ====================================
      // 7. CHECK NULLABLE FEATURES
      // ====================================

      Seq(
        "nullable_features",
        "nonfinite_optional"
      ).foreach { name =>

        val row = rows(name)

        EventSchema.NULLABLE_FEATURES.foreach { feature =>

          require(
            row.isNullAt(row.fieldIndex(feature)),
            s"$feature was not preserved as null"
          )
        }
      }

      println("Nullable feature normalization: SUCCESS")

      // ====================================
      // 8. CHECK NEGATIVE FEATURE
      // ====================================

      require(
        rows("negative_feature")
          .getAs[Double]("init_win_bytes_forward") == -1.0
      )

      println("Negative feature preservation: SUCCESS")

      // ====================================
      // 9. SEPARATE VALID AND REJECTED EVENTS
      // ====================================

      val valid =
        EventValidator.validRecords(validated)

      val rejected =
        EventValidator.rejectedRecords(validated)

      val totalCount = events.count()

      val validCount = valid.count()

      val rejectedCount = rejected.count()

      require(totalCount == 15L)

      require(validCount == 4L)

      require(rejectedCount == 11L)

      require(
        totalCount == validCount + rejectedCount
      )

      require(
        !valid.columns.contains("parse_error") &&
          !valid.columns.contains("rejection_reason") &&
          !valid.columns.contains("raw_message")
      )

      println("Valid and rejected separation: SUCCESS")

      // ====================================
      // 10. REJECTED SCHEMA VERIFICATION
      // ====================================

      require(
        rejected.columns.sameElements(
          PredictionSchema.REJECTED_COLUMNS
        )
      )

      PredictionSchema.REJECTED_SCHEMA.fields.foreach { field =>

        require(
          rejected.schema(field.name).dataType ==
            field.dataType,
          s"Invalid rejected field type: ${field.name}"
        )
      }

      require(
        rejected.filter(
          col("rejection_reason").isNull ||
            col("rejected_at").isNull ||
            col("kafka_partition").isNull ||
            col("kafka_offset").isNull
        ).count() == 0L
      )

      println("Rejected schema compatibility: SUCCESS")

      // ====================================
      // 11. FINAL SUMMARY
      // ====================================

      println("========== REJECTED EVENTS ==========")

      rejected.printSchema()

      rejected
        .select(
          "rejection_reason",
          "kafka_partition",
          "kafka_offset"
        )
        .show(false)

      println("====================================")

      println(s"Input events: $totalCount")

      println(s"Valid events: $validCount")

      println(s"Rejected events: $rejectedCount")

      println("Record conservation: SUCCESS")

      println("ALL EVENT VALIDATOR TESTS PASSED")

      println("====================================")

    } finally {

      spark.stop()

    }
  }
}