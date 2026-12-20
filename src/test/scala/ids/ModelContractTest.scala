package ids

import ids.common.ModelContract
import ids.config.SparkConfig
import ids.ml.ModelEvaluator

import org.apache.spark.ml.linalg.Vectors

object ModelContractTest {

  def main(args: Array[String]): Unit = {

    ModelContract.printSummary()

    require(
      ModelContract.SUPPORTED_MODELS.size == 4
    )

    require(
      ModelContract.BENIGN_LABEL == 0.0
    )

    require(
      ModelContract.ATTACK_LABEL == 1.0
    )

    val spark = SparkConfig.createSession(
      "IDS Model Contract Test"
    )

    import spark.implicits._

    try {

      // Synthetic predictions

      val predictions = Seq(

        // True negatives
        (0.0, 0.0, Vectors.dense(0.9, 0.1)),
        (0.0, 0.0, Vectors.dense(0.8, 0.2)),
        (0.0, 0.0, Vectors.dense(0.7, 0.3)),
        (0.0, 0.0, Vectors.dense(0.6, 0.4)),

        // False positive
        (0.0, 1.0, Vectors.dense(0.4, 0.6)),

        // True positives
        (1.0, 1.0, Vectors.dense(0.1, 0.9)),
        (1.0, 1.0, Vectors.dense(0.2, 0.8)),
        (1.0, 1.0, Vectors.dense(0.3, 0.7)),
        (1.0, 1.0, Vectors.dense(0.2, 0.8)),

        // False negative
        (1.0, 0.0, Vectors.dense(0.6, 0.4))

      ).toDF(

        ModelContract.LABEL_COL,

        ModelContract.PREDICTION_COL,

        ModelContract.RAW_PREDICTION_COL
      )

      val result = ModelEvaluator.evaluate(

        predictions,

        "synthetic_test",

        "validation"
      )

      ModelEvaluator.printResult(result)

      // Confusion matrix assertions

      require(result.total_records == 10)

      require(result.true_positive == 4)

      require(result.true_negative == 4)

      require(result.false_positive == 1)

      require(result.false_negative == 1)

      // Metric assertions

      def approximatelyEqual(
                              a: Double,
                              b: Double
                            ): Boolean = {

        math.abs(a - b) < 0.000001
      }

      require(
        approximatelyEqual(result.accuracy, 0.8)
      )

      require(
        approximatelyEqual(result.attack_precision, 0.8)
      )

      require(
        approximatelyEqual(result.attack_recall, 0.8)
      )

      require(
        approximatelyEqual(result.attack_f1, 0.8)
      )

      require(
        approximatelyEqual(result.macro_f1, 0.8)
      )

      require(
        approximatelyEqual(result.weighted_f1, 0.8)
      )

      require(
        approximatelyEqual(
          result.false_positive_rate,
          0.2
        )
      )

      require(
        approximatelyEqual(
          result.false_negative_rate,
          0.2
        )
      )

      // Model manifest validation

      val manifest = ModelContract.ModelManifest(

        model_name = "logistic_regression",

        model_version = "1.0.0",

        schema_version = "1.0",

        spark_version = spark.version,

        feature_columns = Seq(
          "flow_duration",
          "total_fwd_packets"
        ),

        feature_count = 2,

        label_mapping = Map(
          "BENIGN" -> 0.0,
          "ATTACK" -> 1.0
        ),

        hyperparameters = Map(
          "maxIter" -> "10"
        ),

        training_date = "2026-12-20",

        validation_metrics = Map(
          "attack_f1" -> 0.8
        ),

        decision_threshold = 0.5,

        dataset_version = "synthetic-test"
      )

      ModelContract.validateManifest(manifest)

      println("Model manifest validation: SUCCESS")

      println("\n====================================")

      println("ALL MODEL CONTRACT TESTS PASSED")

      println("====================================")

    } finally {

      spark.stop()
    }
  }
}