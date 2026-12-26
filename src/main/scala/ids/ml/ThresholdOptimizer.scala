package ids.ml

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object ThresholdOptimizer {

  def evaluateThresholds(
                          validation: DataFrame,
                          modelPath: String,
                          variant: String,
                          spark: SparkSession,
                          thresholdValues: Seq[Double] =
                          (1 until 40).map(_ / 40.0)
                        ): DataFrame = {

    println(s"Evaluating model: $variant")

    val model = PipelineModel.load(modelPath)

    val scores = model.transform(validation)
      .select(
        col("binary_label"),
        vector_to_array(col("probability"))
          .getItem(1)
          .as("attack_probability")
      )

    import spark.implicits._

    require(
      thresholdValues.nonEmpty,
      "At least one threshold is required"
    )

    require(
      thresholdValues.forall(t => t > 0.0 && t < 1.0),
      "Thresholds must be between 0 and 1"
    )

    val thresholds = thresholdValues
      .distinct
      .sorted
      .toDF("threshold")

    val results = scores
      .crossJoin(broadcast(thresholds))
      .withColumn(
        "predicted_label",
        when(
          col("attack_probability") > col("threshold"),
          1.0
        ).otherwise(0.0)
      )
      .groupBy("threshold")
      .agg(

        sum(
          when(
            col("binary_label") === 1.0 &&
              col("predicted_label") === 1.0,
            1
          ).otherwise(0)
        ).as("tp"),

        sum(
          when(
            col("binary_label") === 0.0 &&
              col("predicted_label") === 0.0,
            1
          ).otherwise(0)
        ).as("tn"),

        sum(
          when(
            col("binary_label") === 0.0 &&
              col("predicted_label") === 1.0,
            1
          ).otherwise(0)
        ).as("fp"),

        sum(
          when(
            col("binary_label") === 1.0 &&
              col("predicted_label") === 0.0,
            1
          ).otherwise(0)
        ).as("fn")
      )

    results
      .withColumn("model", lit(variant))
      .withColumn(
        "accuracy",
        (col("tp") + col("tn")) /
          (col("tp") + col("tn") + col("fp") + col("fn"))
      )
      .withColumn(
        "attack_precision",
        when(
          col("tp") + col("fp") > 0,
          col("tp") / (col("tp") + col("fp"))
        ).otherwise(0.0)
      )
      .withColumn(
        "attack_recall",
        col("tp") / (col("tp") + col("fn"))
      )
      .withColumn(
        "attack_f1",
        (col("tp") * 2.0) /
          (col("tp") * 2.0 + col("fp") + col("fn"))
      )
      .withColumn(
        "false_positive_rate",
        col("fp") / (col("fp") + col("tn"))
      )
      .withColumn(
        "false_negative_rate",
        col("fn") / (col("fn") + col("tp"))
      )
      .select(
        "model",
        "threshold",
        "tp",
        "tn",
        "fp",
        "fn",
        "accuracy",
        "attack_precision",
        "attack_recall",
        "attack_f1",
        "false_positive_rate",
        "false_negative_rate"
      )
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Threshold Optimization")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      println("====================================")
      println("IDS - THRESHOLD OPTIMIZATION")
      println("====================================")

      val validation = spark.read.parquet(
        "data/processed/validation"
      )

      val unweighted = evaluateThresholds(
        validation,
        "models/logistic_regression_candidates/unweighted",
        "unweighted",
        spark
      )

      val weighted = evaluateThresholds(
        validation,
        "models/logistic_regression_candidates/weighted",
        "weighted",
        spark
      )

      val results = unweighted
        .unionByName(weighted)
        .cache()

      try {

        val experiments = results.count()

        require(experiments == 78)

        println(s"Threshold experiments: $experiments")

        val rankingWindow = Window
          .partitionBy("model")
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate"),
            desc("threshold")
          )

        println("========== DEFAULT THRESHOLD ==========")

        results
          .filter(col("threshold") === 0.5)
          .show(false)

        println("========== BEST F1 BY MODEL ==========")

        results
          .withColumn(
            "rank",
            row_number().over(rankingWindow)
          )
          .filter(col("rank") === 1)
          .drop("rank")
          .show(false)

        println("========== BEST F1 WITH FPR <= 5% ==========")

        results
          .filter(col("false_positive_rate") <= 0.05)
          .withColumn(
            "rank",
            row_number().over(rankingWindow)
          )
          .filter(col("rank") === 1)
          .drop("rank")
          .show(false)

        println("========== TOP 10 CONFIGURATIONS ==========")

        results
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate")
          )
          .show(10, false)

        results
          .orderBy("model", "threshold")
          .coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv("results/evaluation/threshold_optimization")

        println("Threshold results exported: SUCCESS")

        val elapsed =
          (System.nanoTime() - start) / 1e9

        println("====================================")
        println("THRESHOLD OPTIMIZATION COMPLETED")
        println(f"Execution time: $elapsed%.2f seconds")
        println("====================================")

      } finally {

        results.unpersist()

      }

    } finally {

      spark.stop()

    }
  }
}