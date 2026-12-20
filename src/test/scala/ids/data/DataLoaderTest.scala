package ids.data

import ids.config.SparkConfig
import ids.common.FeatureSchema

import org.apache.spark.sql.functions._

object DataLoaderTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkConfig.createSession(
      "CICIDS2017 Data Loader Test"
    )

    try {

      val df = DataLoader.load(spark)

      println("\n========== DATASET SCHEMA ==========")

      df.printSchema()

      println("\n========== DATASET SAMPLE ==========")

      df.select(
        "flow_id",
        "source_ip",
        "destination_ip",
        "protocol",
        "timestamp_raw",
        "flow_duration",
        "label",
        "source_file"
      ).show(5, false)

      println("\n========== FILE DISTRIBUTION ==========")

      val distribution = df

        .groupBy("source_file")

        .count()

        .orderBy("source_file")

      distribution.show(20, false)

      val total = distribution

        .agg(sum("count"))

        .first()

        .getLong(0)

      println(s"Total records: $total")

      println(s"Total columns: ${df.columns.length}")

      val missingFeatures =
        FeatureSchema.ALL_NUMERIC_FEATURES
          .filterNot(df.columns.contains)

      require(
        missingFeatures.isEmpty,
        s"Missing features: ${missingFeatures.mkString(", ")}"
      )

      require(
        total == 3119345L,
        s"Unexpected record count: $total"
      )

      require(df.columns.length == 85)

      require(
        df.columns.distinct.length ==
          df.columns.length
      )

      println("\n====================================")

      println("ALL DATA LOADER TESTS PASSED")

      println("====================================")

    } finally {

      spark.stop()
    }
  }
}