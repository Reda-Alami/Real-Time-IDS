package ids.data

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object DuplicateAuditTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Duplicate Audit Test")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "64")
      .config("spark.sql.codegen.wholeStage", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      val df = spark.read.parquet(
        CleanedDatasetExport.OutputPath
      )

      println(
        s"Baseline features: " +
          DuplicateAudit.baselineFeatures(df).length
      )

      val audit = DuplicateAudit.analyze(df)
        .cache()

      println("========== DUPLICATE AUDIT ==========")

      audit.show(false)

      val results = audit.collect()

      require(
        results.length == 2,
        "Expected two audit results"
      )

      results.foreach { row =>

        val total = row.getAs[Long](
          "total_records"
        )

        val groups = row.getAs[Long](
          "distinct_groups"
        )

        val excess = row.getAs[Long](
          "excess_records"
        )

        val conflicts = row.getAs[Long](
          "binary_conflict_groups"
        )

        require(
          total == 2830743L,
          "Unexpected record count"
        )

        require(
          total - groups == excess,
          "Inconsistent duplicate statistics"
        )

        require(
          conflicts <= groups,
          "Invalid conflict count"
        )
      }

      val content = results.find(
        _.getAs[String]("audit_type") ==
          "EXACT_CONTENT"
      ).get

      val features = results.find(
        _.getAs[String]("audit_type") ==
          "BASELINE_FEATURES"
      ).get

      require(
        content.getAs[Long](
          "binary_conflict_groups"
        ) == 0L,
        "Inconsistent exact content grouping"
      )

      require(
        features.getAs[Long](
          "distinct_groups"
        ) <= content.getAs[Long](
          "distinct_groups"
        ),
        "Inconsistent feature grouping"
      )

      println(
        "========== DUPLICATE PERCENTAGES =========="
      )

      audit.withColumn(

        "excess_percentage",

        round(
          col("excess_records") * 100.0 /
            col("total_records"),
          4
        )

      ).select(
        "audit_type",
        "excess_records",
        "excess_percentage"
      ).show(false)

      audit.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("results/quality/duplicate_audit")

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("ALL DUPLICATE AUDIT TESTS PASSED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

      audit.unpersist()

    } finally {

      spark.stop()

    }
  }
}