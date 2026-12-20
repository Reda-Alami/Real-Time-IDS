package ids.common

import org.apache.spark.sql.types._

object PredictionSchema {

  val SCHEMA: StructType = StructType(Seq(

    // Event metadata

    StructField("schema_version", StringType, false),

    StructField("event_id", StringType, false),

    StructField("flow_id", StringType, false),

    StructField("source_ip", StringType, false),

    StructField("destination_ip", StringType, false),

    StructField("source_port", IntegerType, false),

    StructField("destination_port", IntegerType, false),

    StructField("protocol", IntegerType, false),

    StructField("timestamp_raw", StringType, false),

    // Time information

    StructField("published_at", TimestampType, false),

    StructField("kafka_timestamp", TimestampType, false),

    StructField("processed_at", TimestampType, false),

    // Machine Learning output

    StructField("prediction", DoubleType, false),

    StructField("predicted_class", StringType, false),

    StructField("attack_probability", DoubleType, false),

    // Model traceability

    StructField("model_name", StringType, false),

    StructField("model_version", StringType, false),

    // Performance monitoring

    StructField("latency_ms", LongType, false)
  ))

  val ALERT_SCHEMA: StructType = StructType(

    SCHEMA.fields ++ Array(

      StructField("alert_id", StringType, false),

      StructField("intrusion_type", StringType, false)
    )
  )

  val REJECTED_SCHEMA: StructType = StructType(Seq(

    StructField("raw_message", StringType, true),

    StructField("rejection_reason", StringType, false),

    StructField("rejected_at", TimestampType, false),

    StructField("kafka_partition", IntegerType, false),

    StructField("kafka_offset", LongType, false)
  ))

  val PREDICTION_COLUMNS: Array[String] =
    SCHEMA.fieldNames

  val ALERT_COLUMNS: Array[String] =
    ALERT_SCHEMA.fieldNames

  val REJECTED_COLUMNS: Array[String] =
    REJECTED_SCHEMA.fieldNames

  val BENIGN_CLASS = "BENIGN"

  val ATTACK_CLASS = "ATTACK"

  val UNKNOWN_INTRUSION_TYPE = "UNKNOWN"

  def printSummary(): Unit = {

    println("====================================")
    println("IDS PREDICTION SCHEMA")
    println("====================================")

    println(s"Prediction fields: ${SCHEMA.fields.length}")

    println(s"Alert fields: ${ALERT_SCHEMA.fields.length}")

    println(s"Rejected fields: ${REJECTED_SCHEMA.fields.length}")
  }
}