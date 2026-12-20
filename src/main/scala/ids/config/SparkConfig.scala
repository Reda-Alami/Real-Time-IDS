package ids.config

import org.apache.spark.sql.SparkSession

object SparkConfig {

  def createSession(
                     appName: String = ProjectConfig.APP_NAME,
                     master: String = ProjectConfig.SPARK_MASTER
                   ): SparkSession = {

    val spark = SparkSession.builder()

      .appName(appName)

      .master(master)

      .config(
        "spark.sql.shuffle.partitions", "8"
      )

      .config(
        "spark.default.parallelism", "4"
      )

      .config(
        "spark.sql.adaptive.enabled", "true"
      )

      .config(
        "spark.sql.adaptive.coalescePartitions.enabled",
        "true"
      )

      .config(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
      )

      .config(
        "spark.sql.session.timeZone", "UTC"
      )

      .config(
        "spark.ui.enabled", "true"
      )

      .config(
        "spark.sql.streaming.metricsEnabled", "true"
      )

      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    spark
  }
}