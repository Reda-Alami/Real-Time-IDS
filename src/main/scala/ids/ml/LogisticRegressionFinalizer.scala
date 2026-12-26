package ids.ml

import ids.common.ModelContract
import ids.config.ProjectConfig
import ids.features.FeaturePipeline

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.classification.LogisticRegressionModel
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel

import org.json4s.DefaultFormats
import org.json4s.jackson.Serialization.writePretty

import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

object LogisticRegressionFinalizer {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Logistic Regression Finalization")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println("====================================")
      println("LOGISTIC REGRESSION FINALIZATION")
      println("====================================")

      val candidatePath =
        "models/logistic_regression_candidates/lr_tuning_01"

      val finalPath = ModelContract.modelPath(
        ModelContract.LOGISTIC_REGRESSION
      )

      val threshold = 0.725

      // ====================================
      // 1. LOAD SELECTED CANDIDATE
      // ====================================

      val pipeline = PipelineModel.load(candidatePath)

      val classifier = pipeline.stages.last
        .asInstanceOf[LogisticRegressionModel]

      require(classifier.numFeatures == 68)

      println("Selected candidate: lr_tuning_01")
      println(s"Original threshold: ${classifier.getThreshold}")

      // ====================================
      // 2. APPLY OPTIMIZED THRESHOLD
      // ====================================

      classifier.setThreshold(threshold)

      println(
        s"Optimized threshold: ${classifier.getThreshold}"
      )

      // ====================================
      // 3. SAVE FINAL PIPELINE
      // ====================================

      pipeline.write
        .overwrite()
        .save(finalPath)

      println(s"Final pipeline saved: $finalPath")

      // ====================================
      // 4. RELOAD AND VERIFY
      // ====================================

      val reloaded = PipelineModel.load(finalPath)

      val reloadedClassifier = reloaded.stages.last
        .asInstanceOf[LogisticRegressionModel]

      require(
        math.abs(
          reloadedClassifier.getThreshold - threshold
        ) < 1e-12,
        "Decision threshold persistence failed."
      )

      println("Pipeline reload: SUCCESS")
      println("Decision threshold verification: SUCCESS")

      // ====================================
      // 5. FEATURE MANIFEST
      // ====================================

      val assembler = reloaded.stages.collectFirst {

        case stage: VectorAssembler => stage

      }.getOrElse {

        throw new IllegalStateException(
          "VectorAssembler not found."
        )
      }

      val selectedFeatures = assembler
        .getInputCols
        .map(_.stripSuffix("_imputed"))
        .toSeq

      require(selectedFeatures.size == 68)

      require(
        FeaturePipeline
          .assemblerInputs(selectedFeatures)
          .sameElements(assembler.getInputCols)
      )

      println("Feature configuration: SUCCESS")

      // ====================================
      // 6. FINAL VALIDATION
      // ====================================

      val validation = spark.read.parquet(
        ProjectConfig.VALIDATION_DATA_PATH
      )

      val inferenceStart = System.nanoTime()

      val predictions = reloaded
        .transform(validation)
        .select(
          "binary_label",
          "prediction",
          "rawPrediction",
          "probability"
        )
        .persist(StorageLevel.DISK_ONLY)

      try {

        val predictionCount = predictions.count()

        val inferenceTimeMs =
          (System.nanoTime() - inferenceStart) / 1000000L

        require(predictionCount == 393150L)

        val result = ModelEvaluator.evaluate(
          predictions,
          ModelContract.LOGISTIC_REGRESSION,
          "validation",
          69987L,
          inferenceTimeMs
        )

        ModelEvaluator.printResult(result)

        // Verify consistency with threshold optimization.

        require(result.true_positive == 66786L)
        require(result.true_negative == 304902L)
        require(result.false_positive == 10409L)
        require(result.false_negative == 11053L)

        println("Confusion matrix verification: SUCCESS")

        require(
          result.false_positive_rate <= 0.05,
          "FPR constraint not satisfied."
        )

        // ====================================
        // 7. LABEL-FREE INFERENCE TEST
        // ====================================

        val inferenceSample = validation
          .limit(10)
          .drop(
            "label",
            "binary_label",
            "class_weight"
          )

        val samplePredictions = reloaded
          .transform(inferenceSample)
          .select("prediction", "probability")
          .collect()

        require(samplePredictions.length == 10)

        println("Inference without labels: SUCCESS")

        // ====================================
        // 8. EXPORT VALIDATION METRICS
        // ====================================

        val evaluationPath =
          "results/evaluation/logistic_regression"

        ModelEvaluator.exportResults(
          Seq(result),
          s"$evaluationPath/selected",
          spark
        )

        // ====================================
        // 9. CREATE MODEL MANIFEST
        // ====================================

        val manifest = ModelContract.ModelManifest(

          model_name =
            ModelContract.LOGISTIC_REGRESSION,

          model_version =
            "1.0.0",

          schema_version =
            ModelContract.SCHEMA_VERSION,

          spark_version =
            spark.version,

          feature_columns =
            selectedFeatures,

          feature_count =
            selectedFeatures.size,

          label_mapping = Map(
            "BENIGN" -> 0.0,
            "ATTACK" -> 1.0
          ),

          hyperparameters = Map(
            "candidate" -> "lr_tuning_01",
            "regParam" -> "0.001",
            "maxIter" -> "60",
            "actualIterations" -> "60",
            "elasticNetParam" -> "0.0",
            "standardization" -> "true",
            "classWeighting" -> "true",
            "benignWeight" -> "0.621147",
            "attackWeight" -> "2.563601",
            "imputation" -> "median"
          ),

          training_date =
            "2026-12-21",

          validation_metrics = Map(
            "accuracy" -> result.accuracy,
            "attack_precision" -> result.attack_precision,
            "attack_recall" -> result.attack_recall,
            "attack_f1" -> result.attack_f1,
            "macro_f1" -> result.macro_f1,
            "weighted_f1" -> result.weighted_f1,
            "false_positive_rate" -> result.false_positive_rate,
            "false_negative_rate" -> result.false_negative_rate,
            "roc_auc" -> result.roc_auc,
            "pr_auc" -> result.pr_auc
          ),

          decision_threshold =
            threshold,

          dataset_version =
            "CICIDS2017-GraphX-v1"
        )

        ModelContract.validateManifest(manifest)

        println("Model manifest validation: SUCCESS")

        // ====================================
        // 10. SAVE MANIFEST AS JSON
        // ====================================

        implicit val formats: DefaultFormats.type =
          DefaultFormats

        val manifestJson = writePretty(manifest)

        val manifestBytes =
          manifestJson.getBytes(StandardCharsets.UTF_8)

        Files.write(
          Paths.get(finalPath, "manifest.json"),
          manifestBytes
        )

        Files.write(
          Paths.get(evaluationPath, "manifest.json"),
          manifestBytes
        )

        println("Model manifest exported: SUCCESS")

        println("====================================")
        println("LOGISTIC REGRESSION FINALIZED")
        println("====================================")

      } finally {

        predictions.unpersist()

      }

    } finally {

      spark.stop()

    }
  }
}