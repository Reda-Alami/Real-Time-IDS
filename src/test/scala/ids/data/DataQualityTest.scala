package ids.data

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object DataQualityTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Data Quality Test")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.codegen.wholeStage", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      val df = spark.read.parquet(
        CleanedDatasetExport.OutputPath
      )

      val quality = DataQuality.analyze(df)
        .cache()

      println("========== QUALITY SUMMARY ==========")

      val summary = quality.agg(

        count(lit(1)).as("total_columns"),

        sum("missing_count")
          .as("total_missing_values"),

        sum("nan_count")
          .as("total_nan_values"),

        sum("infinite_count")
          .as("total_infinite_values"),

        sum(
          when(
            col("is_constant"),
            1L
          ).otherwise(0L)
        ).as("constant_columns")
      )

      summary.show(false)

      println("========== MISSING VALUES ==========")

      quality
        .filter(col("missing_count") > 0)
        .select(
          "feature",
          "total_records",
          "missing_count"
        )
        .show(false)

      println("========== CONSTANT FEATURES ==========")

      quality
        .filter(col("is_constant"))
        .select(
          "feature",
          "role",
          "min_value",
          "max_value"
        )
        .show(79, false)

      DataQuality.validate(quality)

      val result = summary.first()

      require(
        result.getAs[Long](
          "total_missing_values"
        ) == 5734L,
        "Unexpected number of missing values"
      )

      quality.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("results/quality/numerical_quality")

      summary.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("results/quality/numerical_summary")

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("ALL DATA QUALITY TESTS PASSED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

      quality.unpersist()

    } finally {

      spark.stop()

    }
  }
}