package ids.ml

import ids.common.ModelContract
import ids.config.ProjectConfig

import org.apache.spark.ml.{
  Pipeline,
  PipelineModel,
  PipelineStage
}

import org.apache.spark.ml.classification.RandomForestClassifier
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel

object RandomForestTrainer {

  def main(args: Array[String]): Unit = {

    val weighted = args.contains("--weighted")

    val variant =
      if (weighted) "weighted"
      else "unweighted"

    val spark = SparkSession.builder()
      .appName(s"IDS Random Forest - $variant")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println("====================================")
      println("IDS - RANDOM FOREST")
      println("====================================")

      println(s"Training variant: $variant")

      val train = spark.read.parquet(
        ProjectConfig.TRAIN_DATA_PATH
      )

      val validation = spark.read.parquet(
        ProjectConfig.VALIDATION_DATA_PATH
      )

      val preprocessing = PipelineModel.load(
        "models/feature_preprocessing"
      )

      println("Preprocessing loaded: SUCCESS")

      val preparedTrain =
        preprocessing.transform(train)

      val trainingData =

        if (weighted) {

          val weights = ClassWeights.compute(train)

          ClassWeights
            .applyWeights(preparedTrain, weights)
            .select(
              "features",
              "binary_label",
              "class_weight"
            )

        } else {

          preparedTrain.select(
            "features",
            "binary_label"
          )
        }

      // ====================================
      // RANDOM FOREST CONFIGURATION
      // ====================================

      val rf = new RandomForestClassifier()
        .setFeaturesCol("features")
        .setLabelCol("binary_label")
        .setPredictionCol("prediction")
        .setProbabilityCol("probability")
        .setRawPredictionCol("rawPrediction")
        .setNumTrees(20)
        .setMaxDepth(6)
        .setMaxBins(32)
        .setImpurity("gini")
        .setFeatureSubsetStrategy("sqrt")
        .setMaxMemoryInMB(64)
        .setSeed(42L)

      if (weighted) {

        rf.setWeightCol("class_weight")

      }

      println("========== MODEL CONFIGURATION ==========")

      println(s"Number of trees: ${rf.getNumTrees}")
      println(s"Max depth: ${rf.getMaxDepth}")
      println(s"Max bins: ${rf.getMaxBins}")
      println(s"Impurity: ${rf.getImpurity}")

      println(
        s"Feature subset: ${rf.getFeatureSubsetStrategy}"
      )

      println(s"Class weighting: $weighted")

      // ====================================
      // TRAINING
      // ====================================

      println("Training Random Forest...")

      val trainingStart = System.nanoTime()

      val classifier = rf.fit(trainingData)

      val trainingTimeMs =
        (System.nanoTime() - trainingStart) / 1000000L

      println("Model training: SUCCESS")

      println(s"Features: ${classifier.numFeatures}")
      println(s"Trained trees: ${classifier.trees.length}")

      // Assemble the complete fitted pipeline.

      val stages: Array[PipelineStage] =

        preprocessing.stages.map(
          stage => stage: PipelineStage
        ) ++ Array[PipelineStage](classifier)

      val fullPipeline = new Pipeline()
        .setStages(stages)
        .fit(train)

      // ====================================
      // VALIDATION
      // ====================================

      println("========== VALIDATION ==========")

      val inferenceStart = System.nanoTime()

      val predictions = fullPipeline
        .transform(validation)
        .select(
          "binary_label",
          "prediction",
          "rawPrediction",
          "probability"
        )
        .persist(StorageLevel.DISK_ONLY)

      try {

        val count = predictions.count()

        val inferenceTimeMs =
          (System.nanoTime() - inferenceStart) / 1000000L

        require(count == 393150L)

        val result = ModelEvaluator.evaluate(

          predictions,

          s"${ModelContract.RANDOM_FOREST}_$variant",

          "validation",

          trainingTimeMs,

          inferenceTimeMs
        )

        ModelEvaluator.printResult(result)

        ModelEvaluator.exportResults(
          Seq(result),
          s"results/evaluation/random_forest/$variant",
          spark
        )

        // ====================================
        // INFERENCE WITHOUT LABELS
        // ====================================

        val sample = validation
          .limit(10)
          .drop(
            "label",
            "binary_label",
            "class_weight"
          )

        val samplePredictions = fullPipeline
          .transform(sample)
          .select("prediction", "probability")
          .collect()

        require(samplePredictions.length == 10)

        println("Inference without labels: SUCCESS")

        // ====================================
        // SAVE CANDIDATE
        // ====================================

        val modelPath =
          s"models/random_forest_candidates/$variant"

        fullPipeline.write
          .overwrite()
          .save(modelPath)

        println(s"Pipeline saved: $modelPath")

        println("====================================")
        println("RANDOM FOREST TRAINING COMPLETED")
        println("====================================")

      } finally {

        predictions.unpersist(blocking = true)

      }

    } finally {

      spark.stop()

    }
  }
}