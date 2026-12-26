package ids.ml

import org.apache.spark.ml.{
  Pipeline,
  PipelineModel,
  PipelineStage
}
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel

object LogisticRegressionTrainer {

  def main(args: Array[String]): Unit = {

    val weighted = args.contains("--weighted")

    val variant =
      if (weighted) "weighted"
      else "unweighted"

    val spark = SparkSession.builder()
      .appName(s"IDS Logistic Regression - $variant")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println("====================================")
      println("IDS - LOGISTIC REGRESSION")
      println("====================================")
      println(s"Training variant: $variant")

      val train = spark.read.parquet(
        "data/processed/train"
      )

      val validation = spark.read.parquet(
        "data/processed/validation"
      )

      // Load the preprocessing fitted on training data.
      val preprocessing = PipelineModel.load(
        "models/feature_preprocessing"
      )

      println("Preprocessing pipeline loaded: SUCCESS")

      val preparedTrain = preprocessing.transform(train)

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

      val lr = new LogisticRegression()
        .setFeaturesCol("features")
        .setLabelCol("binary_label")
        .setPredictionCol("prediction")
        .setProbabilityCol("probability")
        .setRawPredictionCol("rawPrediction")
        .setFamily("binomial")
        .setMaxIter(30)
        .setRegParam(0.01)
        .setElasticNetParam(0.0)
        .setStandardization(true)
        .setThreshold(0.5)
        .setTol(1e-6)

      if (weighted) {
        lr.setWeightCol("class_weight")
      }

      println("========== MODEL CONFIGURATION ==========")
      println(s"Max iterations: ${lr.getMaxIter}")
      println(s"Regularization: ${lr.getRegParam}")
      println(s"Threshold: ${lr.getThreshold}")
      println(s"Class weighting: $weighted")

      println("Training Logistic Regression...")

      val trainingStart = System.nanoTime()

      val classifier = lr.fit(trainingData)

      val trainingTimeMs =
        (System.nanoTime() - trainingStart) / 1000000L

      println("Model training: SUCCESS")

      println(
        s"Iterations: ${classifier.summary.totalIterations}"
      )

      // Combine the fitted preprocessing stages
      // and fitted classifier into a single pipeline.
      val stages: Array[PipelineStage] =
        preprocessing.stages.map(
          stage => stage: PipelineStage
        ) ++ Array[PipelineStage](classifier)

      val fullPipeline = new Pipeline()
        .setStages(stages)
        .fit(train)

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

        val predictionCount = predictions.count()

        val inferenceTimeMs =
          (System.nanoTime() - inferenceStart) / 1000000L

        println(s"Validation predictions: $predictionCount")

        val result = ModelEvaluator.evaluate(
          predictions,
          s"logistic_regression_$variant",
          "validation",
          trainingTimeMs,
          inferenceTimeMs
        )

        ModelEvaluator.printResult(result)

        ModelEvaluator.exportResults(
          Seq(result),
          s"results/evaluation/logistic_regression/$variant",
          spark
        )

        require(
          predictionCount == 393150L,
          "Unexpected validation record count."
        )

        // Verify inference without labels or weights.
        val inferenceSample = validation
          .limit(5)
          .drop("label", "binary_label", "class_weight")

        val sampleCount = fullPipeline
          .transform(inferenceSample)
          .select("prediction", "probability")
          .collect()
          .length

        require(sampleCount == 5)

        println("Inference without labels: SUCCESS")

        val modelPath =
          s"models/logistic_regression_candidates/$variant"

        fullPipeline.write
          .overwrite()
          .save(modelPath)

        println(s"Pipeline saved: $modelPath")

        println("====================================")
        println("LOGISTIC REGRESSION TRAINING COMPLETED")
        println("====================================")

      } finally {

        predictions.unpersist()

      }

    } finally {

      spark.stop()

    }
  }
}