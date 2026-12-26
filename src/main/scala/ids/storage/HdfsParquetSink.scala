package ids.storage

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types.StructType

object HdfsParquetSink {

  def start(
             events: DataFrame,
             expectedSchema: StructType,
             outputPath: String,
             checkpointPath: String,
             queryName: String,
             trigger: Trigger
           ): StreamingQuery = {

    // ====================================
    // 1. VALIDATE STREAMING INPUT
    // ====================================

    require(
      events.isStreaming,
      "Expected a streaming DataFrame"
    )

    require(
      outputPath.trim.nonEmpty,
      "Output path is required"
    )

    require(
      checkpointPath.trim.nonEmpty,
      "Checkpoint path is required"
    )

    val output = outputPath.stripSuffix("/")

    val checkpoint = checkpointPath.stripSuffix("/")

    require(
      output != checkpoint &&
        !checkpoint.startsWith(output + "/") &&
        !output.startsWith(checkpoint + "/"),
      "Output and checkpoint paths must be separate"
    )

    require(
      queryName.trim.nonEmpty,
      "Query name is required"
    )

    // ====================================
    // 2. VALIDATE OUTPUT SCHEMA
    // ====================================

    expectedSchema.fields.foreach { field =>

      require(
        events.columns.contains(field.name),
        s"Missing column: ${field.name}"
      )

      require(
        events.schema(field.name).dataType ==
          field.dataType,
        s"Invalid data type: ${field.name}"
      )
    }

    val outputEvents = events.select(
      expectedSchema.fieldNames.map(
        name => col(name)
      ): _*
    )

    // ====================================
    // 3. DISPLAY CONFIGURATION
    // ====================================

    println("====================================")
    println("IDS - HDFS PARQUET SINK")
    println("====================================")

    println(s"Query: $queryName")

    println(s"Output path: $outputPath")

    println(s"Checkpoint: $checkpointPath")

    println(s"Columns: ${outputEvents.columns.length}")

    println("Format: Parquet")

    println("Compression: snappy")

    println("Output mode: append")

    // ====================================
    // 4. START STREAMING QUERY
    // ====================================

    val query = outputEvents.writeStream
      .format("parquet")
      .outputMode("append")
      .queryName(queryName)
      .option("path", outputPath)
      .option("checkpointLocation", checkpointPath)
      .option("compression", "snappy")
      .trigger(trigger)
      .start()

    println("HDFS streaming sink started: SUCCESS")

    query
  }
}