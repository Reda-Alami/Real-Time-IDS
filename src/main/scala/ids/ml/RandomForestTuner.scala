package ids.ml

import ids.config.ProjectConfig

import org.apache.spark.ml.{
  Pipeline,
  PipelineModel,
  PipelineStage
}

import org.apache.spark.ml.classification.RandomForestClassifier

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

import scala.collection.mutable.ArrayBuffer

object RandomForestTuner {

  case class Experiment(
                         name: String,
                         numTrees: Int,
                         maxDepth: Int,
                         maxBins: Int,
                         weighted: Boolean
                       )

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Random Forest Tuning")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val globalStart = System.nanoTime()

    val evaluatedResults = ArrayBuffer.empty[DataFrame]

    try {

      println("====================================")
      println("IDS - RANDOM FOREST TUNING")
      println("====================================")

      val train = spark.read.parquet(
        ProjectConfig.TRAIN_DATA_PATH
      )

      val validation = spark.read.parquet(
        ProjectConfig.VALIDATION_DATA_PATH
      )

      val preprocessing = PipelineModel.load(
        "models/feature_preprocessing"
      )

      val weights = ClassWeights.compute(train)

      val preparedTrain = preprocessing.transform(train)

      val unweightedTrain = preparedTrain.select(
        "features",
        "binary_label"
      )

      val weightedTrain = ClassWeights
        .applyWeights(preparedTrain, weights)
        .select(
          "features",
          "binary_label",
          "class_weight"
        )

      // ====================================
      // 1. LOAD EXISTING BASELINE RESULTS
      // ====================================

      val baselines = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(
          "results/evaluation/random_forest_threshold_optimization/all_configurations"
        )
        .withColumn("num_trees", lit(20))
        .withColumn("max_depth", lit(6))
        .withColumn("max_bins", lit(32))
        .withColumn(
          "weighted",
          col("model") === "rf_weighted"
        )
        .withColumn(
          "training_time_ms",
          when(
            col("weighted"),
            lit(102005L)
          ).otherwise(lit(123442L))
        )
        .withColumn(
          "model_path",
          when(
            col("weighted"),
            lit("models/random_forest_candidates/weighted")
          ).otherwise(
            lit("models/random_forest_candidates/unweighted")
          )
        )
        .cache()

      evaluatedResults += baselines

      require(baselines.count() == 78L)

      println("Existing baseline results: SUCCESS")

      // ====================================
      // 2. HYPERPARAMETER GRID
      // ====================================

      val experiments = Seq(

        Experiment("rf_tuning_01", 20, 10, 32, false),
        Experiment("rf_tuning_02", 20, 10, 32, true),

        Experiment("rf_tuning_03", 40, 10, 32, false),
        Experiment("rf_tuning_04", 40, 10, 32, true),

        Experiment("rf_tuning_05", 80, 10, 32, false),
        Experiment("rf_tuning_06", 80, 10, 32, true),

        Experiment("rf_tuning_07", 40, 14, 32, false),
        Experiment("rf_tuning_08", 40, 14, 32, true),

        Experiment("rf_tuning_09", 40, 10, 64, false),
        Experiment("rf_tuning_10", 40, 10, 64, true),

        Experiment("rf_tuning_11", 80, 14, 64, false),
        Experiment("rf_tuning_12", 80, 14, 64, true)
      )

      experiments.foreach { experiment =>

        println("====================================")
        println(s"EXPERIMENT: ${experiment.name}")
        println("====================================")

        println(s"Trees: ${experiment.numTrees}")
        println(s"Depth: ${experiment.maxDepth}")
        println(s"Bins: ${experiment.maxBins}")
        println(s"Weighted: ${experiment.weighted}")

        val trainingData =

          if (experiment.weighted)
            weightedTrain

          else
            unweightedTrain

        val rf = new RandomForestClassifier()
          .setFeaturesCol("features")
          .setLabelCol("binary_label")
          .setPredictionCol("prediction")
          .setProbabilityCol("probability")
          .setRawPredictionCol("rawPrediction")
          .setNumTrees(experiment.numTrees)
          .setMaxDepth(experiment.maxDepth)
          .setMaxBins(experiment.maxBins)
          .setFeatureSubsetStrategy("sqrt")
          .setImpurity("gini")
          .setMaxMemoryInMB(128)
          .setSeed(42L)

        if (experiment.weighted) {

          rf.setWeightCol("class_weight")

        }

        // ====================================
        // 3. TRAIN MODEL
        // ====================================

        val trainingStart = System.nanoTime()

        val classifier = rf.fit(trainingData)

        val trainingTimeMs =

          (System.nanoTime() - trainingStart) / 1000000L

        println("Training: SUCCESS")

        println(
          f"Training time: ${trainingTimeMs / 1000.0}%.2f seconds"
        )

        println(s"Trained trees: ${classifier.trees.length}")

        // ====================================
        // 4. SAVE FULL PIPELINE
        // ====================================

        val stages: Array[PipelineStage] =

          preprocessing.stages.map(
            stage => stage: PipelineStage
          ) ++ Array[PipelineStage](classifier)

        val fullPipeline = new Pipeline()
          .setStages(stages)
          .fit(train)

        val modelPath =
          s"models/random_forest_candidates/${experiment.name}"

        fullPipeline.write
          .overwrite()
          .save(modelPath)

        println(s"Candidate saved: $modelPath")

        // ====================================
        // 5. THRESHOLD OPTIMIZATION
        // ====================================

        val metrics = ThresholdOptimizer
          .evaluateThresholds(

            validation,

            modelPath,

            experiment.name,

            spark
          )
          .withColumn(
            "num_trees",
            lit(experiment.numTrees)
          )
          .withColumn(
            "max_depth",
            lit(experiment.maxDepth)
          )
          .withColumn(
            "max_bins",
            lit(experiment.maxBins)
          )
          .withColumn(
            "weighted",
            lit(experiment.weighted)
          )
          .withColumn(
            "training_time_ms",
            lit(trainingTimeMs)
          )
          .withColumn(
            "model_path",
            lit(modelPath)
          )
          .cache()

        evaluatedResults += metrics

        require(metrics.count() == 39L)
        metrics
          .orderBy("threshold")
          .coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv(
            s"results/evaluation/random_forest_tuning/individual/${experiment.name}"
          )

        println(
          s"Intermediate results saved: ${experiment.name}"
        )

        println("========== BEST CANDIDATE ==========")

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
      // 6. GLOBAL COMPARISON
      // ====================================

      val allResults = evaluatedResults.reduce(
        (left, right) => left.unionByName(right)
      )

      val totalExperiments = allResults.count()

      val expectedExperiments =
        78L + experiments.size.toLong * 39L

      require(
        totalExperiments == expectedExperiments,
        "Unexpected number of configurations."
      )
      println(s"Total configurations: $totalExperiments")

      val rankingWindow = Window
        .partitionBy("model")
        .orderBy(
          desc("attack_f1"),
          asc("false_positive_rate"),
          desc("threshold")
        )

      def rankCandidates(maxFpr: Double): DataFrame = {

        allResults
          .filter(
            col("false_positive_rate") <= maxFpr
          )
          .withColumn(
            "rank",
            row_number().over(rankingWindow)
          )
          .filter(col("rank") === 1)
          .drop("rank")
          .orderBy(
            desc("attack_f1"),
            asc("false_positive_rate"),
            asc("model")
          )
      }

      val bestCandidates = rankCandidates(0.05)

      val strictCandidates = rankCandidates(0.01)

      println("========== BEST F1 WITH FPR <= 5% ==========")

      bestCandidates.select(
        "model",
        "num_trees",
        "max_depth",
        "weighted",
        "threshold",
        "accuracy",
        "attack_precision",
        "attack_recall",
        "attack_f1",
        "false_positive_rate",
        "training_time_ms"
      ).show(false)

      println("========== BEST F1 WITH FPR <= 1% ==========")

      strictCandidates.select(
        "model",
        "num_trees",
        "max_depth",
        "weighted",
        "threshold",
        "attack_precision",
        "attack_recall",
        "attack_f1",
        "false_positive_rate"
      ).show(false)

      println("========== WINNING CONFIGURATION ==========")

      bestCandidates.show(1, false)

      // ====================================
      // 7. EXPORT RESULTS
      // ====================================

      val outputPath =
        "results/evaluation/random_forest_tuning"

      allResults
        .orderBy("model", "threshold")
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/all_configurations")

      bestCandidates
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/best_candidates")

      strictCandidates
        .coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(s"$outputPath/strict_candidates")

      println("Results export: SUCCESS")

      val elapsed =
        (System.nanoTime() - globalStart) / 1e9

      println("====================================")
      println("RANDOM FOREST TUNING COMPLETED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

    } finally {

      evaluatedResults.foreach(
        _.unpersist(blocking = true)
      )

      spark.stop()

    }
  }
}