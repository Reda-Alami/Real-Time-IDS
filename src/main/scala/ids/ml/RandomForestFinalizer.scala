
package ids.ml

import ids.common.ModelContract
import ids.config.ProjectConfig
import ids.features.FeaturePipeline

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.classification.RandomForestClassificationModel
import org.apache.spark.ml.feature.VectorAssembler

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

import org.json4s.DefaultFormats
import org.json4s.jackson.Serialization.writePretty

import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

object RandomForestFinalizer {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Random Forest Finalization")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    import spark.implicits._

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      println("====================================")
      println("RANDOM FOREST FINALIZATION")
      println("====================================")

      // ====================================
      // 1. LOAD WINNING CONFIGURATION
      // ====================================

      val winners = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(
          "results/evaluation/random_forest_fine_threshold/winning_configuration"
        )
        .collect()

      require(
        winners.length == 1,
        "Exactly one winning configuration is required"
      )

      val winner = winners.head

      val candidateName =
        winner.getAs[String]("model")

      val candidatePath =
        winner.getAs[String]("model_path")

      val threshold =
        winner.getAs[Double]("threshold")

      val trainingTimeMs =
        winner.getAs[Number]("training_time_ms").longValue()

      val expectedTrees =
        winner.getAs[Number]("num_trees").intValue()

      val expectedDepth =
        winner.getAs[Number]("max_depth").intValue()

      val expectedBins =
        winner.getAs[Number]("max_bins").intValue()

      val finalPath = ModelContract.modelPath(
        ModelContract.RANDOM_FOREST
      )

      val evaluationPath =
        "results/evaluation/random_forest"

      println(s"Selected candidate: $candidateName")
      println(s"Decision threshold: $threshold")

      require(threshold > 0.0 && threshold < 1.0)

      // ====================================
      // 2. LOAD TRAINED PIPELINE
      // ====================================

      val pipeline = PipelineModel.load(candidatePath)

      val classifier = pipeline.stages.last
        .asInstanceOf[RandomForestClassificationModel]

      require(classifier.numFeatures == 68)

      require(
        classifier.getNumTrees == expectedTrees
      )

      require(
        classifier.getMaxDepth == expectedDepth
      )

      require(
        classifier.getMaxBins == expectedBins
      )

      println("========== MODEL CONFIGURATION ==========")
      println(s"Features: ${classifier.numFeatures}")
      println(s"Trees: ${classifier.getNumTrees}")
      println(s"Max depth: ${classifier.getMaxDepth}")
      println(s"Max bins: ${classifier.getMaxBins}")
      println(
        s"Total tree nodes: ${classifier.trees.map(_.numNodes).sum}"
      )

      // ====================================
      // 3. APPLY OPTIMIZED THRESHOLD
      // ====================================

      val decisionThresholds = Array(
        1.0 - threshold,
        threshold
      )

      classifier.setThresholds(decisionThresholds)

      println(
        s"Optimized thresholds: " +
          classifier.getThresholds.mkString("[", ", ", "]")
      )

      // ====================================
      // 4. SAVE FINAL PIPELINE
      // ====================================

      pipeline.write
        .overwrite()
        .save(finalPath)

      println(s"Final pipeline saved: $finalPath")

      val reloaded = PipelineModel.load(finalPath)

      val reloadedClassifier = reloaded.stages.last
        .asInstanceOf[RandomForestClassificationModel]

      require(
        reloadedClassifier.getThresholds
          .zip(decisionThresholds)
          .forall {
            case (actual, expected) =>
              math.abs(actual - expected) < 1e-12
          }
      )

      println("Pipeline reload: SUCCESS")
      println("Decision threshold verification: SUCCESS")

      // ====================================
      // 5. VERIFY FEATURE CONFIGURATION
      // ====================================

      val assembler = reloaded.stages.collectFirst {
        case stage: VectorAssembler => stage
      }.getOrElse {
        throw new IllegalStateException(
          "VectorAssembler not found"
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
          ModelContract.RANDOM_FOREST,
          "validation",
          trainingTimeMs,
          inferenceTimeMs
        )

        ModelEvaluator.printResult(result)

        // ====================================
        // 7. CONFUSION MATRIX VERIFICATION
        // ====================================

        require(
          result.true_positive ==
            winner.getAs[Number]("tp").longValue()
        )

        require(
          result.true_negative ==
            winner.getAs[Number]("tn").longValue()
        )

        require(
          result.false_positive ==
            winner.getAs[Number]("fp").longValue()
        )

        require(
          result.false_negative ==
            winner.getAs[Number]("fn").longValue()
        )

        require(
          result.false_positive_rate <= 0.05
        )

        println("Confusion matrix verification: SUCCESS")

        // ====================================
        // 8. INFERENCE WITHOUT LABELS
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
        // 9. FEATURE IMPORTANCES
        // ====================================

        val importances =
          reloadedClassifier.featureImportances.toArray

        require(
          importances.length == selectedFeatures.size
        )

        require(
          math.abs(importances.sum - 1.0) < 1e-6
        )

        val importanceRows = selectedFeatures
          .zip(importances)
          .sortBy {
            case (_, importance) => -importance
          }
          .zipWithIndex
          .map {
            case ((feature, importance), index) =>

              (
                index + 1,
                feature,
                importance,
                importance * 100.0
              )
          }

        val featureImportanceDF = importanceRows.toDF(
          "rank",
          "feature",
          "importance",
          "importance_percentage"
        )

        println("========== TOP 20 FEATURES ==========")

        featureImportanceDF
          .orderBy("rank")
          .show(20, false)

        println(s"Feature importances sum: ${importances.sum}")

        featureImportanceDF
          .orderBy("rank")
          .coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv(s"$evaluationPath/feature_importances")

        println("Feature importances exported: SUCCESS")

        // ====================================
        // 10. EXPORT VALIDATION METRICS
        // ====================================

        ModelEvaluator.exportResults(
          Seq(result),
          s"$evaluationPath/selected",
          spark
        )

        // ====================================
        // 11. CREATE MODEL MANIFEST
        // ====================================

        val manifest = ModelContract.ModelManifest(

          model_name =
            ModelContract.RANDOM_FOREST,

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
            "candidate" -> candidateName,
            "numTrees" -> expectedTrees.toString,
            "maxDepth" -> expectedDepth.toString,
            "maxBins" -> expectedBins.toString,
            "impurity" -> reloadedClassifier.getImpurity,
            "featureSubsetStrategy" ->
              reloadedClassifier.getFeatureSubsetStrategy,
            "seed" -> reloadedClassifier.getSeed.toString,
            "classWeighting" ->
              winner.getAs[Boolean]("weighted").toString,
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
        // 12. SAVE MANIFEST
        // ====================================

        implicit val formats: DefaultFormats.type =
          DefaultFormats

        val manifestJson = writePretty(manifest)

        val manifestBytes =
          manifestJson.getBytes(StandardCharsets.UTF_8)

        Files.createDirectories(
          Paths.get(evaluationPath)
        )

        Files.write(
          Paths.get(finalPath, "manifest.json"),
          manifestBytes
        )

        Files.write(
          Paths.get(evaluationPath, "manifest.json"),
          manifestBytes
        )

        println("Model manifest exported: SUCCESS")

        val elapsed =
          (System.nanoTime() - start) / 1e9

        println("====================================")
        println("RANDOM FOREST FINALIZED")
        println(f"Execution time: $elapsed%.2f seconds")
        println("====================================")

      } finally {

        predictions.unpersist(blocking = true)
      }

    } finally {

      spark.stop()
    }
  }
}
