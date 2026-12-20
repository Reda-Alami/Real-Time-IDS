package ids.data

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DoubleType

object DataCleanerTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Data Cleaner Test")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.codegen.wholeStage", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      val start = System.nanoTime()

      val raw = DataLoader.load(spark)

      val prepared = DataCleaner.prepare(raw)

      println("====================================")
      println("CICIDS2017 - DATA CLEANING")
      println("====================================")

      // Aggregate statistics without caching raw data

      val audit = prepared
        .groupBy("cleaning_status")
        .agg(

          count(lit(1)).as("records"),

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
          ).as("null_flow_packets")
        )
        .cache()

      println("========== CLEANING AUDIT ==========")

      audit.show(false)

      val rows = audit.collect()

      val counts = rows.map { row =>

        row.getAs[String]("cleaning_status") ->
          row.getAs[Long]("records")

      }.toMap

      val total = counts.values.sum

      val validCount =
        counts.getOrElse("VALID", 0L)

      val rejectedCount =
        total - validCount

      val unlabelledCount =
        counts.getOrElse("UNLABELLED", 0L)

      val unknownCount =
        counts.getOrElse("UNKNOWN_LABEL", 0L)

      val invalidNumericCount =
        counts.getOrElse("INVALID_NUMERIC", 0L)

      val cleaned =
        DataCleaner.validRecords(prepared)

      val validStats = rows.find(
        _.getAs[String]("cleaning_status") == "VALID"
      ).get

      val benignCount =
        validStats.getAs[Long]("benign_records")

      val attackCount =
        validStats.getAs[Long]("attack_records")

      println("========== CLEANING SUMMARY ==========")

      println(s"Initial records: $total")
      println(s"Valid records: $validCount")
      println(s"Rejected records: $rejectedCount")
      println(s"Missing labels: $unlabelledCount")
      println(s"Unknown labels: $unknownCount")
      println(s"Invalid numeric rows: $invalidNumericCount")
      println(s"BENIGN records: $benignCount")
      println(s"ATTACK records: $attackCount")
      println(s"Cleaned columns: ${cleaned.columns.length}")

      println(
        f"Retention rate: ${validCount * 100.0 / total}%.2f%%"
      )

      println("========== IMPUTATION REQUIREMENTS ==========")

      println(
        s"Flow Bytes/s nulls: " +
          validStats.getAs[Long]("null_flow_bytes")
      )

      println(
        s"Flow Packets/s nulls: " +
          validStats.getAs[Long]("null_flow_packets")
      )

      // Validation

      require(
        total == 3119345L,
        "Unexpected raw record count"
      )

      require(
        unlabelledCount == 288602L,
        "Unexpected missing label count"
      )

      require(
        unknownCount == 0L,
        "Unknown labels detected"
      )

      require(
        invalidNumericCount == 0L,
        "Unexpected invalid numerical records"
      )

      require(
        validCount == 2830743L,
        "Unexpected valid record count"
      )

      require(
        benignCount == 2273097L,
        "Unexpected BENIGN count"
      )

      require(
        attackCount == 557646L,
        "Unexpected ATTACK count"
      )

      require(
        cleaned.columns.length == 86,
        "Unexpected cleaned schema size"
      )

      require(
        cleaned.schema("binary_label").dataType ==
          DoubleType,
        "Invalid binary label type"
      )

      require(
        cleaned.schema("flow_duration").dataType ==
          DoubleType,
        "Invalid numerical feature type"
      )

      require(
        !cleaned.columns.contains("cleaning_status"),
        "Internal cleaning status should be excluded"
      )

      println("========== NORMALIZED LABEL SAMPLE ==========")

      cleaned.filter(
          col("label").startsWith("WEB ATTACK")
        )
        .select(
          "label",
          "binary_label",
          "flow_duration"
        )
        .show(5, false)

      // Export lightweight analytical results

      audit.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("results/quality/cleaning_audit")

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("ALL DATA CLEANER TESTS PASSED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

      audit.unpersist()

    } finally {

      spark.catalog.clearCache()
      spark.stop()

    }
  }
}