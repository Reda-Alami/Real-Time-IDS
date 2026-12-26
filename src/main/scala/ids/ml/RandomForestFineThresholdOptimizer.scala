
package ids.ml

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

import scala.collection.JavaConverters._

object RandomForestFineThresholdOptimizer {

  private case class Candidate(
                                name: String,
                                center: Int
                              )

  private val candidates = Seq(
    Candidate("rf_tuning_08", 100),
    Candidate("rf_tuning_12", 120),
    Candidate("rf_tuning_11", 60)
  )

  private val outputPath =
    "results/evaluation/random_forest_fine_threshold"

  private def export(
                      df: DataFrame,
                      name: String
                    ): Unit = {

    df.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(s"$outputPath/$name")
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - RF Fine Threshold Optimization")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      println("====================================")
      println("RF - FINE THRESHOLD OPTIMIZATION")
      println("====================================")

      val validation = spark.read.parquet(
        "data/processed/validation"
      )

      val coarseResults = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(
          "results/evaluation/random_forest_tuning/all_configurations"
        )

      val confusionColumns = Seq(
        "tp", "tn", "fp", "fn"
      )

      val candidateResults = candidates.map { candidate =>

        val thresholds =
          ((candidate.center - 10) to
            (candidate.center + 10))
            .map(_ / 200.0)

        val modelPath =
          s"models/random_forest_candidates/${candidate.name}"

        println("====================================")
        println(s"MODEL: ${candidate.name}")
        println("====================================")
        println(s"Threshold min: ${thresholds.min}")
        println(s"Threshold max: ${thresholds.max}")
        println("Threshold step: 0.005")
        println(s"Configurations: ${thresholds.size}")

        val evaluated =
          ThresholdOptimizer.evaluateThresholds(
            validation,
            modelPath,
            candidate.name,
            spark,
            thresholds
          )

        // Materialize only the 21 aggregated rows.
        // This avoids repeated model inference.
        val rows = evaluated.collect()

        require(
          rows.length == 21,
          s"Unexpected threshold count for ${candidate.name}"
        )

        val result = spark.createDataFrame(
          rows.toSeq.asJava,
          evaluated.schema
        )

        val originalThreshold =
          candidate.center / 200.0

        // Verify the original threshold against the
        // previous optimization results.
        val reference = coarseResults
          .filter(
            col("model") === candidate.name &&
              abs(
                col("threshold") - originalThreshold
              ) < 1e-9
          )
          .select(
            confusionColumns.map(
              c => col(c).cast("long")
            ): _*
          )
          .collect()

        val reproduced = result
          .filter(
            abs(
              col("threshold") - originalThreshold
            ) < 1e-9
          )
          .select(
            confusionColumns.map(
              c => col(c).cast("long")
            ): _*
          )
          .collect()

        require(
          reference.length == 1 &&
            reproduced.length == 1 &&
            reference.head == reproduced.head,
          s"Baseline verification failed: ${candidate.name}"
        )

        println(
          "Original threshold verification: SUCCESS"
        )

        val invalidRows = result.filter(
          col("tp") + col("tn") +
            col("fp") + col("fn") =!= 393150L
        ).count()

        require(
          invalidRows == 0,
          "Validation record count mismatch"
        )

        println("========== BEST CONFIGURATION ==========")

        result
          .filter(col("false_positive_rate") <= 0.05)
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate"),
            desc("threshold")
          )
          .show(1, false)

        result
      }

      val fineResults =
        candidateResults.reduce(_.unionByName(_))

      // Recover the existing model hyperparameters.
      val metadata = coarseResults
        .filter(
          col("model").isin(
            candidates.map(_.name): _*
          )
        )
        .select(
          "model",
          "num_trees",
          "max_depth",
          "max_bins",
          "weighted",
          "training_time_ms",
          "model_path"
        )
        .distinct()

      require(
        metadata.count() == candidates.size,
        "Candidate metadata verification failed"
      )

      val results = fineResults
        .join(metadata, Seq("model"), "inner")
        .cache()

      try {

        val total = results.count()

        require(total == 63)

        println(s"Total fine configurations: $total")

        val ranking = Window
          .partitionBy("model")
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate"),
            desc("threshold")
          )

        val bestCandidates = results
          .filter(col("false_positive_rate") <= 0.05)
          .withColumn(
            "rank",
            row_number().over(ranking)
          )
          .filter(col("rank") === 1)
          .drop("rank")
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate"),
            desc("threshold")
          )

        println("========== BEST F1 BY MODEL ==========")

        bestCandidates.select(
          "model",
          "threshold",
          "accuracy",
          "attack_precision",
          "attack_recall",
          "attack_f1",
          "false_positive_rate",
          "false_negative_rate"
        ).show(false)

        println("========== BEST WITH FPR <= 1% ==========")

        results
          .filter(col("false_positive_rate") <= 0.01)
          .withColumn(
            "rank",
            row_number().over(ranking)
          )
          .filter(col("rank") === 1)
          .drop("rank")
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate")
          )
          .show(false)

        val winner = bestCandidates.limit(1)

        println("========== WINNING CONFIGURATION ==========")

        winner.show(false)

        require(
          winner.count() == 1,
          "No valid winning configuration"
        )

        export(
          results.orderBy("model", "threshold"),
          "all_configurations"
        )

        export(
          bestCandidates,
          "best_candidates"
        )

        export(
          winner,
          "winning_configuration"
        )

        println("Results export: SUCCESS")

      } finally {

        results.unpersist(blocking = true)
      }

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("RF FINE THRESHOLD OPTIMIZATION COMPLETED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

    } finally {

      spark.stop()
    }
  }
}
