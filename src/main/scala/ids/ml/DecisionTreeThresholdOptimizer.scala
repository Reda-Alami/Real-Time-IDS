package ids.ml

import ids.config.ProjectConfig
import java.nio.file.{Files, Paths}
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/** Validation only. The saved trees and their default prediction rules remain unchanged. */
object DecisionTreeThresholdOptimizer {
  case class Result(model: String, threshold: Double, shared_grid: Boolean,
    tp: Long, tn: Long, fp: Long, fn: Long, accuracy: Double,
    attack_precision: Double, attack_recall: Double, attack_f1: Double,
    false_positive_rate: Double, false_negative_rate: Double)

  private val grid = (1 to 39).map(i => i / 40.0).toSet
  private val models = Seq(
    ("dt_unweighted_d15_b64_m5_entropy", 356L, 208L),
    ("dt_weighted_d15_b64_m5_entropy", 636L, 120L))
  private val output = "results/evaluation/decision_tree_thresholds_v1"

  // Keep one count per distinct leaf score and label, not a row per event per threshold.
  private def sweep(name: String, scores: DataFrame): Vector[Result] = {
    val bins = scores.groupBy("score", "binary_label").count().collect().map { r =>
      val p = r.getDouble(0)
      val y = r.getDouble(1)
      require(p >= 0.0 && p <= 1.0 && (y == 0.0 || y == 1.0), "Invalid score or label")
      (p, y, r.getLong(2))
    }.sortBy(_._1)
    val positives = bins.filter(_._2 == 1.0).map(_._3).sum
    val negatives = bins.filter(_._2 == 0.0).map(_._3).sum
    require(positives == 77839L && negatives == 315311L, "Unexpected validation distribution")
    // Strict comparison: a tied score is BENIGN. Endpoints are diagnostic.
    val thresholds = (grid ++ bins.map(_._1) + 0.0 + 1.0).toVector.sorted
    var tp = positives
    var fp = negatives
    var i = 0
    thresholds.map { t =>
      while (i < bins.length && bins(i)._1 <= t) {
        val (_, y, n) = bins(i)
        if (y == 1.0) tp -= n else fp -= n
        i += 1
      }
      val fn = positives - tp
      val tn = negatives - fp
      Result(name, t, grid.contains(t), tp, tn, fp, fn,
        (tp + tn).toDouble / (positives + negatives),
        if (tp + fp == 0L) 0.0 else tp.toDouble / (tp + fp),
        tp.toDouble / positives, 2.0 * tp / (2.0 * tp + fp + fn),
        fp.toDouble / negatives, fn.toDouble / positives)
    }
  }

  private def best(rows: Seq[Result]): Result =
    rows.minBy(r => (-r.attack_f1, r.false_positive_rate, math.abs(r.threshold - 0.5), r.threshold))

  private def summary(title: String, r: Result): Unit = {
    println(s"$title | ${r.model} | threshold=${r.threshold} | FP=${r.fp} | FN=${r.fn}" +
      f" | F1=${100 * r.attack_f1}%.5f%% | recall=${100 * r.attack_recall}%.5f%%" +
      f" | FPR=${100 * r.false_positive_rate}%.5f%%")
  }

  def main(args: Array[String]): Unit = {
    require(args.isEmpty, "No arguments expected")
    require(!Files.exists(Paths.get(output)), s"Output exists: $output. Archive it before rerunning.")
    val spark = SparkSession.builder().appName("IDS Decision Tree Thresholds")
      .master(ProjectConfig.SPARK_MASTER).config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._
    try {
      val validation = spark.read.parquet(ProjectConfig.VALIDATION_DATA_PATH)
      val all = models.flatMap { case (name, expectedFP, expectedFN) =>
        val path = s"runtime/decision_tree_tuning_v1/$name/pipeline"
        val pipeline = PipelineModel.load(path)
        val start = System.nanoTime()
        val scores = pipeline.transform(validation)
          .select(col("binary_label"), col("probability"),
            vector_to_array(col("probability")).getItem(1).as("score"))
          .persist(StorageLevel.DISK_ONLY)
        try {
          require(scores.count() == 393150L)
          val ms = (System.nanoTime() - start) / 1000000L
          val rows = sweep(name, scores)
          val base = rows.find(_.threshold == 0.5).get
          require(base.fp == expectedFP && base.fn == expectedFN,
            s"Default threshold differs from the full ranking for $name: FP=${base.fp}, FN=${base.fn}")
          val shared = rows.filter(_.shared_grid)
          require(shared.size == 39)
          val chosen = best(shared)
          summary("DEFAULT", base)
          summary("BEST SHARED GRID", chosen)
          summary("BEST EXPLORATORY", best(rows))
          val predictions = scores.withColumn("prediction",
            when(col("score") > chosen.threshold, 1.0).otherwise(0.0))
            .withColumn("rawPrediction", col("probability")).drop("score")
          // No training here. ms covers validation scoring and materialization only.
          val result = ModelEvaluator.evaluate(predictions, name, "validation", 0L, ms)
          ModelEvaluator.printResult(result)
          rows
        } finally scores.unpersist(blocking = true)
      }
      summary("FINAL SHARED GRID", best(all.filter(_.shared_grid)))
      all.toDF().coalesce(1).orderBy(desc("attack_f1"), asc("false_positive_rate"),
        asc("model"), asc("threshold")).write.mode("errorifexists").option("header", "true").csv(output)
      println(s"Saved validation thresholds: $output")
    } finally spark.stop()
  }
}
