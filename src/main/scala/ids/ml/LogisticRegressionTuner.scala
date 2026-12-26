package ids.ml

import org.apache.spark.ml.{
  Pipeline,
  PipelineModel,
  PipelineStage
}
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

import scala.collection.mutable.ArrayBuffer

object LogisticRegressionTuner {

  case class Experiment(
                         name: String,
                         regParam: Double,
                         maxIter: Int
                       )

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Logistic Regression Tuning")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val globalStart = System.nanoTime()

    val evaluatedResults = ArrayBuffer.empty[DataFrame]

    try {

      println("====================================")
      println("IDS - LOGISTIC REGRESSION TUNING")
      println("====================================")

      // Load training and validation datasets only.

      val train = spark.read.parquet(
        "data/processed/train"
      )

      val validation = spark.read.parquet(
        "data/processed/validation"
      )

      val preprocessing = PipelineModel.load(
        "models/feature_preprocessing"
      )

      println("Preprocessing loaded: SUCCESS")

      // Class weights computed only on training data.

      val weights = ClassWeights.compute(train)

      val trainingData = ClassWeights
        .applyWeights(
          preprocessing.transform(train),
          weights
        )
        .select(
          "features",
          "binary_label",
          "class_weight"
        )

      def evaluateCandidate(
                             name: String,
                             path: String,
                             regParam: Double,
                             maxIter: Int,
                             actualIterations: Int,
                             weighted: Boolean,
                             trainingTimeMs: Long
                           ): Unit = {

        val metrics = ThresholdOptimizer
          .evaluateThresholds(
            validation,
            path,
            name,
            spark
          )
          .withColumn(
            "reg_param",
            lit(regParam)
          )
          .withColumn(
            "max_iter",
            lit(maxIter)
          )
          .withColumn(
            "actual_iterations",
            lit(actualIterations)
          )
          .withColumn(
            "weighted",
            lit(weighted)
          )
          .withColumn(
            "training_time_ms",
            lit(trainingTimeMs)
          )
          .withColumn(
            "model_path",
            lit(path)
          )
          .cache()

        evaluatedResults += metrics

        val count = metrics.count()

        require(
          count == 39L,
          s"Unexpected threshold count for $name"
        )

        println(s"Candidate evaluated: $name")

        metrics
          .filter(
            col("false_positive_rate") <= 0.05
          )
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate")
          )
          .select(
            "model",
            "threshold",
            "accuracy",
            "attack_precision",
            "attack_recall",
            "attack_f1",
            "false_positive_rate"
          )
          .show(1, false)
      }

      // ====================================
      // EXISTING BASELINE MODELS
      // ====================================

      println("========== BASELINE MODELS ==========")

      evaluateCandidate(
        "lr_unweighted_baseline",
        "models/logistic_regression_candidates/unweighted",
        0.01,
        30,
        30,
        false,
        75197L
      )

      evaluateCandidate(
        "lr_weighted_baseline",
        "models/logistic_regression_candidates/weighted",
        0.01,
        30,
        30,
        true,
        66251L
      )

      // ====================================
      // HYPERPARAMETER GRID
      // ====================================

      val experiments = Seq(

        Experiment(
          "lr_tuning_01",
          0.001,
          60
        ),

        Experiment(
          "lr_tuning_02",
          0.01,
          60
        ),

        Experiment(
          "lr_tuning_03",
          0.1,
          60
        )
      )

      experiments.foreach { experiment =>

        println("====================================")
        println(s"EXPERIMENT: ${experiment.name}")
        println("====================================")

        println(
          s"Regularization: ${experiment.regParam}"
        )

        println(
          s"Max iterations: ${experiment.maxIter}"
        )

        val lr = new LogisticRegression()
          .setFeaturesCol("features")
          .setLabelCol("binary_label")
          .setPredictionCol("prediction")
          .setProbabilityCol("probability")
          .setRawPredictionCol("rawPrediction")
          .setWeightCol("class_weight")
          .setFamily("binomial")
          .setMaxIter(experiment.maxIter)
          .setRegParam(experiment.regParam)
          .setElasticNetParam(0.0)
          .setStandardization(true)
          .setThreshold(0.5)
          .setTol(1e-6)

        val trainingStart = System.nanoTime()

        val classifier = lr.fit(trainingData)

        val trainingTimeMs =
          (System.nanoTime() - trainingStart) / 1000000L

        val actualIterations =
          classifier.summary.totalIterations

        println("Training: SUCCESS")

        println(
          s"Actual iterations: $actualIterations"
        )

        println(
          f"Training time: ${trainingTimeMs / 1000.0}%.2f seconds"
        )

        // Combine fitted preprocessing and classifier.

        val stages: Array[PipelineStage] =
          preprocessing.stages.map(
            stage => stage: PipelineStage
          ) ++ Array[PipelineStage](classifier)

        val fullPipeline = new Pipeline()
          .setStages(stages)
          .fit(train)

        val modelPath =
          s"models/logistic_regression_candidates/${experiment.name}"

        fullPipeline.write
          .overwrite()
          .save(modelPath)

        println(s"Candidate saved: $modelPath")

        // Optimize the threshold for this candidate.

        evaluateCandidate(
          experiment.name,
          modelPath,
          experiment.regParam,
          experiment.maxIter,
          actualIterations,
          true,
          trainingTimeMs
        )
      }

      // ====================================
      // GLOBAL COMPARISON
      // ====================================

      val allResults = evaluatedResults.reduce(
        (left, right) => left.unionByName(right)
      )

      val totalExperiments = allResults.count()

      require(
        totalExperiments == 195L,
        "Unexpected number of experiments."
      )

      println(
        s"Total configurations: $totalExperiments"
      )

      val rankingWindow = Window
        .partitionBy("model")
        .orderBy(
          desc("attack_f1"),
          asc("false_positive_rate"),
          desc("threshold")
        )

      val bestByModel = allResults
        .filter(
          col("false_positive_rate") <= 0.05
        )
        .withColumn(
          "rank",
          row_number().over(rankingWindow)
        )
        .filter(col("rank") === 1)
        .drop("rank")

      val rankedCandidates = bestByModel
        .orderBy(
          desc("attack_f1"),
          asc("false_positive_rate"),
          asc("model")
        )

      println("========== BEST CONFIGURATIONS ==========")

      rankedCandidates
        .select(
          "model",
          "reg_param",
          "actual_iterations",
          "threshold",
          "accuracy",
          "attack_precision",
          "attack_recall",
          "attack_f1",
          "false_positive_rate",
          "training_time_ms"
        )
        .show(false)

      println("========== WINNING CONFIGURATION ==========")

      rankedCandidates.show(1, false)

      // ====================================
      // EXPORT EXPERIMENTAL RESULTS
      // ====================================

      allResults
        .orderBy("model", "threshold")
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(
          "results/evaluation/logistic_regression_tuning/all_configurations"
        )

      rankedCandidates
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(
          "results/evaluation/logistic_regression_tuning/best_candidates"
        )

      println("Results export: SUCCESS")

      val elapsed =
        (System.nanoTime() - globalStart) / 1e9

      println("====================================")
      println("LOGISTIC REGRESSION TUNING COMPLETED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

    } finally {

      evaluatedResults.foreach(_.unpersist())

      spark.stop()

    }
  }
}