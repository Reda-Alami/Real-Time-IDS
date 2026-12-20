package ids.common

import org.apache.spark.sql.types._

object EventSchema {

  val SCHEMA_VERSION = "1.0"

  val EVENT_ID = "event_id"

  val PUBLISHED_AT = "published_at"

  val REQUIRED_METADATA: Array[String] = Array(
    "schema_version",
    "event_id",
    "flow_id",
    "source_ip",
    "destination_ip",
    "source_port",
    "destination_port",
    "protocol",
    "timestamp_raw",
    "published_at"
  )

  val METADATA_SCHEMA: StructType = StructType(Seq(

    StructField("schema_version", StringType, false),

    StructField("event_id", StringType, false),

    StructField("flow_id", StringType, false),

    StructField("source_ip", StringType, false),

    StructField("destination_ip", StringType, false),

    StructField("source_port", IntegerType, false),

    StructField("destination_port", IntegerType, false),

    StructField("protocol", IntegerType, false),

    StructField("timestamp_raw", StringType, false),

    StructField("published_at", TimestampType, false)
  ))

  val FEATURE_FIELDS: Array[StructField] =
    FeatureSchema.FLOW_FEATURES.map { name =>

      StructField(
        name,
        DoubleType,
        FeatureSchema.IMPUTATION_COLUMNS.contains(name)
      )
    }

  val SCHEMA: StructType = StructType(
    METADATA_SCHEMA.fields ++ FEATURE_FIELDS
  )

  val REQUIRED_FEATURES: Array[String] =
    FeatureSchema.FLOW_FEATURES.filterNot(
      FeatureSchema.IMPUTATION_COLUMNS.contains
    )

  val REQUIRED_COLUMNS: Array[String] =
    REQUIRED_METADATA ++ REQUIRED_FEATURES

  val NULLABLE_FEATURES: Array[String] =
    FeatureSchema.IMPUTATION_COLUMNS.clone()

  require(
    SCHEMA.fieldNames.distinct.length == SCHEMA.fields.length,
    "Duplicate event fields detected"
  )

  require(
    !SCHEMA.fieldNames.contains("label") &&
      !SCHEMA.fieldNames.contains("binary_label"),
    "Ground-truth leakage detected"
  )

  def printSummary(): Unit = {

    println("====================================")
    println("IDS EVENT SCHEMA")
    println("====================================")

    println(s"Schema version: $SCHEMA_VERSION")

    println(s"Metadata fields: ${REQUIRED_METADATA.length}")

    println(s"Flow features: ${FEATURE_FIELDS.length}")

    println(s"Total fields: ${SCHEMA.fields.length}")

    println(s"Required fields: ${REQUIRED_COLUMNS.length}")

    println(s"Nullable features: ${NULLABLE_FEATURES.length}")
  }
}