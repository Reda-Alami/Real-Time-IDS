package ids.data

import org.apache.spark.sql.SparkSession

object ExploratoryAnalysisTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Exploratory Analysis Test")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      val df = DataLoader.load(spark)

      val results = ExploratoryAnalysis.analyze(df)

      val summary = results.summary.first()

      require(
        summary.getAs[Long]("total_records") == 3119345L,
        "Unexpected total record count"
      )

      require(
        summary.getAs[Long]("total_files") == 8L,
        "Unexpected number of files"
      )

      require(
        summary.getAs[Long]("known_classes") == 15L,
        "Unexpected number of known classes"
      )

      require(
        summary.getAs[Long]("benign_records") == 2273097L,
        "Unexpected BENIGN count"
      )

      require(
        summary.getAs[Long]("attack_records") == 557646L,
        "Unexpected ATTACK count"
      )

      require(
        summary.getAs[Long]("unlabelled_records") == 288602L,
        "Unexpected unlabelled count"
      )

      require(
        summary.getAs[Long]("unknown_records") == 0L,
        "Unknown labels detected"
      )

      ExploratoryAnalysis.export(results)

      println("====================================")
      println("ALL EXPLORATORY ANALYSIS TESTS PASSED")
      println("====================================")

    } finally {

      spark.catalog.clearCache()
      spark.stop()

    }
  }
}