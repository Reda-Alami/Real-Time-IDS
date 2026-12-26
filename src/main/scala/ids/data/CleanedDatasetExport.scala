package ids.data

import java.nio.file.{Files, Paths}

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DoubleType

object CleanedDatasetExport {

  val OutputPath =
    "data/processed/cleaned_intermediate.parquet"

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Cleaned Dataset Export")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.codegen.wholeStage", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      println("====================================")
      println("CICIDS2017 - CLEANED DATASET EXPORT")
      println("====================================")

      val output = Paths.get(OutputPath)
        .toAbsolutePath

      Files.createDirectories(output.getParent)

      val parquetPath = output.toUri.toString

      val availableSpace =
        Files.getFileStore(output.getParent)
          .getUsableSpace

      val availableGiB =
        availableSpace / math.pow(1024, 3)

      println(
        f"Available disk space: $availableGiB%.2f GiB"
      )

      val verifyOnly =
        args.contains("--verify-only")

      if (!verifyOnly) {

        require(
          availableGiB >= 4.0,
          "Insufficient disk space for export"
        )

        require(
          !Files.exists(output),
          "Output already exists. Use --verify-only"
        )

        // Load raw CICIDS2017 data

        val raw = DataLoader.load(spark)

        // Apply validated cleaning rules

        val cleaned = DataCleaner.clean(raw)

        println("========== PARQUET EXPORT ==========")

        println(s"Output path: $output")
        println("Compression: snappy")

        cleaned.write
          .mode("errorifexists")
          .option("compression", "snappy")
          .parquet(parquetPath)

        println("Parquet export completed")

      } else {

        require(
          Files.exists(output),
          "Parquet output does not exist"
        )
      }

      // Read exported dataset

      println("========== PARQUET VERIFICATION ==========")

      val saved = spark.read.parquet(parquetPath)

      require(
        saved.columns.length == 86,
        "Unexpected number of columns"
      )

      require(
        saved.schema("binary_label").dataType ==
          DoubleType,
        "Invalid binary label type"
      )

      require(
        saved.schema("flow_duration").dataType ==
          DoubleType,
        "Invalid flow duration type"
      )

      val summary = saved.agg(

        count(lit(1)).as("total_records"),

        sum(
          when(
            col("binary_label") === 0.0,
            1L
          ).otherwise(0L)
        ).as("benign_records"),

        sum(
          when(
            col("binary_label") === 1.0,
            1L
          ).otherwise(0L)
        ).as("attack_records"),

        sum(
          when(
            col("flow_bytes_per_second").isNull,
            1L
          ).otherwise(0L)
        ).as("null_flow_bytes"),

        sum(
          when(
            col("flow_packets_per_second").isNull,
            1L
          ).otherwise(0L)
        ).as("null_flow_packets"),

        countDistinct("label")
          .as("known_classes")

      ).first()

      val total = summary.getAs[Long](
        "total_records"
      )

      val benign = summary.getAs[Long](
        "benign_records"
      )

      val attack = summary.getAs[Long](
        "attack_records"
      )

      val nullBytes = summary.getAs[Long](
        "null_flow_bytes"
      )

      val nullPackets = summary.getAs[Long](
        "null_flow_packets"
      )

      val classes = summary.getAs[Long](
        "known_classes"
      )

      println(s"Total records: $total")
      println(s"Total columns: ${saved.columns.length}")
      println(s"BENIGN records: $benign")
      println(s"ATTACK records: $attack")
      println(s"Known classes: $classes")
      println(s"Flow Bytes/s nulls: $nullBytes")
      println(s"Flow Packets/s nulls: $nullPackets")

      // Verify against the validated cleaning audit

      require(total == 2830743L,
        "Record count mismatch")

      require(benign == 2273097L,
        "BENIGN count mismatch")

      require(attack == 557646L,
        "ATTACK count mismatch")

      require(classes == 15L,
        "Class count mismatch")

      require(nullBytes == 2867L,
        "Flow Bytes/s null count mismatch")

      require(nullPackets == 2867L,
        "Flow Packets/s null count mismatch")

      println("Record count verification: SUCCESS")
      println("Class distribution verification: SUCCESS")
      println("Missing values verification: SUCCESS")
      println("Selected schema checks: SUCCESS")

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("PARQUET EXPORT VERIFIED SUCCESSFULLY")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

    } finally {

      spark.stop()

    }
  }
}