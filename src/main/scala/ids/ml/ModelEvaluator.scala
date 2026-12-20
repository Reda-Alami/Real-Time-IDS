package ids.ml

import ids.common.ModelContract

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.storage.StorageLevel

object ModelEvaluator {

  case class EvaluationResult(

                               model_name: String,

                               dataset_name: String,

                               total_records: Long,

                               true_positive: Long,

                               true_negative: Long,

                               false_positive: Long,

                               false_negative: Long,

                               accuracy: Double,

                               attack_precision: Double,

                               attack_recall: Double,

                               attack_f1: Double,

                               benign_precision: Double,

                               benign_recall: Double,

                               benign_f1: Double,

                               macro_f1: Double,

                               weighted_f1: Double,

                               false_positive_rate: Double,

                               false_negative_rate: Double,

                               roc_auc: Double,

                               pr_auc: Double,

                               training_time_ms: Long,

                               inference_time_ms: Long
                             )

  // Avoid division by zero

  private def safeDivide(
                          numerator: Double,
                          denominator: Double
                        ): Double = {

    if (denominator == 0.0)
      0.0
    else
      numerator / denominator
  }

  private def f1Score(
                       precision: Double,
                       recall: Double
                     ): Double = {

    safeDivide(
      2.0 * precision * recall,
      precision + recall
    )
  }

  def evaluate(

                predictions: DataFrame,

                modelName: String,

                datasetName: String,

                trainingTimeMs: Long = 0L,

                inferenceTimeMs: Long = 0L

              ): EvaluationResult = {

    ModelContract.validateColumns(
      predictions,
      Seq(
        ModelContract.LABEL_COL,
        ModelContract.PREDICTION_COL,
        ModelContract.RAW_PREDICTION_COL
      )
    )

    val data = predictions.select(
      ModelContract.LABEL_COL,
      ModelContract.PREDICTION_COL,
      ModelContract.RAW_PREDICTION_COL
    ).persist(StorageLevel.MEMORY_AND_DISK)

    try {

      val label = col(ModelContract.LABEL_COL)

      val prediction = col(
        ModelContract.PREDICTION_COL
      )

      // Validate binary classification values

      val invalidRecords = data.filter(

        label.isNull ||
          prediction.isNull ||
          !label.isin(0.0, 1.0) ||
          !prediction.isin(0.0, 1.0)

      ).limit(1).count()

      require(
        invalidRecords == 0,
        "Invalid binary classification values"
      )

      // Confusion matrix

      val counts = data.groupBy(
        ModelContract.LABEL_COL,
        ModelContract.PREDICTION_COL
      ).count().collect().map { row =>

        (
          (row.getDouble(0), row.getDouble(1)),
          row.getLong(2)
        )

      }.toMap

      val tp = counts.getOrElse((1.0, 1.0), 0L)

      val tn = counts.getOrElse((0.0, 0.0), 0L)

      val fp = counts.getOrElse((0.0, 1.0), 0L)

      val fn = counts.getOrElse((1.0, 0.0), 0L)

      val total = tp + tn + fp + fn

      require(total > 0, "Empty prediction dataset")

      require(
        tp + fn > 0 && tn + fp > 0,
        "Evaluation requires both target classes"
      )

      // Global metrics

      val accuracy = safeDivide(
        tp + tn,
        total
      )

      // Attack metrics

      val attackPrecision = safeDivide(
        tp,
        tp + fp
      )

      val attackRecall = safeDivide(
        tp,
        tp + fn
      )

      val attackF1 = f1Score(
        attackPrecision,
        attackRecall
      )

      // Benign metrics

      val benignPrecision = safeDivide(
        tn,
        tn + fn
      )

      val benignRecall = safeDivide(
        tn,
        tn + fp
      )

      val benignF1 = f1Score(
        benignPrecision,
        benignRecall
      )

      // Aggregated metrics

      val macroF1 =
        (attackF1 + benignF1) / 2.0

      val weightedF1 = safeDivide(

        attackF1 * (tp + fn) +
          benignF1 * (tn + fp),

        total
      )

      // Security metrics

      val falsePositiveRate = safeDivide(
        fp,
        fp + tn
      )

      val falseNegativeRate = safeDivide(
        fn,
        fn + tp
      )

      // ROC-AUC and PR-AUC

      val evaluator =
        new BinaryClassificationEvaluator()

          .setLabelCol(
            ModelContract.LABEL_COL
          )

          .setRawPredictionCol(
            ModelContract.RAW_PREDICTION_COL
          )

      val rocAuc = evaluator
        .setMetricName("areaUnderROC")
        .evaluate(data)

      val prAuc = evaluator
        .setMetricName("areaUnderPR")
        .evaluate(data)

      EvaluationResult(

        modelName,

        datasetName,

        total,

        tp,

        tn,

        fp,

        fn,

        accuracy,

        attackPrecision,

        attackRecall,

        attackF1,

        benignPrecision,

        benignRecall,

        benignF1,

        macroF1,

        weightedF1,

        falsePositiveRate,

        falseNegativeRate,

        rocAuc,

        prAuc,

        trainingTimeMs,

        inferenceTimeMs
      )

    } finally {

      data.unpersist()
    }
  }

  def printResult(
                   result: EvaluationResult
                 ): Unit = {

    println("\n====================================")

    println(s"MODEL: ${result.model_name}")

    println(s"DATASET: ${result.dataset_name}")

    println("====================================")

    println(s"Total records: ${result.total_records}")

    println(
      f"Accuracy: ${result.accuracy * 100}%.2f%%"
    )

    println(
      f"Attack Precision: ${result.attack_precision * 100}%.2f%%"
    )

    println(
      f"Attack Recall: ${result.attack_recall * 100}%.2f%%"
    )

    println(
      f"Attack F1: ${result.attack_f1 * 100}%.2f%%"
    )

    println(
      f"Macro F1: ${result.macro_f1 * 100}%.2f%%"
    )

    println(
      f"Weighted F1: ${result.weighted_f1 * 100}%.2f%%"
    )

    println(
      f"False Positive Rate: ${result.false_positive_rate * 100}%.2f%%"
    )

    println(
      f"False Negative Rate: ${result.false_negative_rate * 100}%.2f%%"
    )

    println(f"ROC-AUC: ${result.roc_auc}%.4f")

    println(f"PR-AUC: ${result.pr_auc}%.4f")

    println("\nCONFUSION MATRIX")

    println("                 Predicted")

    println("                 BENIGN   ATTACK")

    println(
      f"Actual BENIGN    ${result.true_negative}%6d   ${result.false_positive}%6d"
    )

    println(
      f"Actual ATTACK    ${result.false_negative}%6d   ${result.true_positive}%6d"
    )

    println(
      s"\nTraining time: ${result.training_time_ms} ms"
    )

    println(
      s"Inference time: ${result.inference_time_ms} ms"
    )
  }

  def exportResults(

                     results: Seq[EvaluationResult],

                     outputPath: String,

                     spark: org.apache.spark.sql.SparkSession

                   ): Unit = {

    import spark.implicits._

    results.toDF()

      .coalesce(1)

      .write

      .mode("overwrite")

      .option("header", "true")

      .csv(outputPath)
  }
}