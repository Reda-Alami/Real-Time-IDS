package ids.ml

import ids.config.ProjectConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object RandomForestThresholdOptimizer {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Random Forest Threshold Optimization")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      println("====================================")
      println("RANDOM FOREST THRESHOLD OPTIMIZATION")
      println("====================================")

      val validation = spark.read.parquet(
        ProjectConfig.VALIDATION_DATA_PATH
      )

      // ====================================
      // 1. UNWEIGHTED MODEL
      // ====================================

      val unweighted = ThresholdOptimizer
        .evaluateThresholds(

          validation,

          "models/random_forest_candidates/unweighted",

          "rf_unweighted",

          spark
        )

      // ====================================
      // 2. WEIGHTED MODEL
      // ====================================

      val weighted = ThresholdOptimizer
        .evaluateThresholds(

          validation,

          "models/random_forest_candidates/weighted",

          "rf_weighted",

          spark
        )

      // ====================================
      // 3. COMBINE RESULTS
      // ====================================

      val results = unweighted
        .unionByName(weighted)
        .cache()

      try {

        val total = results.count()

        require(total == 78L)

        println(s"Threshold experiments: $total")

        val rankingWindow = Window
          .partitionBy("model")
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate"),
            desc("threshold")
          )

        // ====================================
        // 4. BASELINE VERIFICATION
        // ====================================

        println("========== DEFAULT THRESHOLD ==========")

        val defaultResults = results
          .filter(col("threshold") === 0.5)

        defaultResults.show(false)

        val baselineCounts = defaultResults
          .select("model", "tp", "tn", "fp", "fn")
          .collect()
          .map { row =>

            row.getString(0) -> (
              row.getLong(1),
              row.getLong(2),
              row.getLong(3),
              row.getLong(4)
            )
          }
          .toMap

        require(
          baselineCounts("rf_unweighted") ==
            ((70400L, 314791L, 520L, 7439L))
        )

        require(
          baselineCounts("rf_weighted") ==
            ((74722L, 303682L, 11629L, 3117L))
        )

        println("Baseline matrix verification: SUCCESS")

        // ====================================
        // 5. BEST F1 BY MODEL
        // ====================================

        println("========== BEST F1 BY MODEL ==========")

        results
          .withColumn(
            "rank",
            row_number().over(rankingWindow)
          )
          .filter(col("rank") === 1)
          .drop("rank")
          .show(false)

        // ====================================
        // 6. FPR CONSTRAINT: 5%
        // ====================================

        val bestCandidates = results
          .filter(
            col("false_positive_rate") <= 0.05
          )
          .withColumn(
            "rank",
            row_number().over(rankingWindow)
          )
          .filter(col("rank") === 1)
          .drop("rank")
          .orderBy(desc("attack_f1"))

        println("========== BEST F1 WITH FPR <= 5% ==========")

        bestCandidates.show(false)

        // ====================================
        // 7. STRICTER FPR CONSTRAINT: 1%
        // ====================================

        println("========== BEST F1 WITH FPR <= 1% ==========")

        results
          .filter(
            col("false_positive_rate") <= 0.01
          )
          .withColumn(
            "rank",
            row_number().over(rankingWindow)
          )
          .filter(col("rank") === 1)
          .drop("rank")
          .orderBy(desc("attack_f1"))
          .show(false)

        // ====================================
        // 8. TOP CONFIGURATIONS
        // ====================================

        println("========== TOP 10 CONFIGURATIONS ==========")

        results
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate")
          )
          .show(10, false)

        // ====================================
        // 9. EXPORT
        // ====================================

        val outputPath =
          "results/evaluation/random_forest_threshold_optimization"

        results
          .orderBy("model", "threshold")
          .coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv(s"$outputPath/all_configurations")

        bestCandidates
          .coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv(s"$outputPath/best_candidates")

        println("Results export: SUCCESS")

        val elapsed =
          (System.nanoTime() - start) / 1e9

        println("====================================")
        println("RF THRESHOLD OPTIMIZATION COMPLETED")
        println(f"Execution time: $elapsed%.2f seconds")
        println("====================================")

      } finally {

        results.unpersist(blocking = true)

      }

    } finally {

      spark.stop()

    }
  }
}