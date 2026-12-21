package ids.ml

import ids.config.ProjectConfig
import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.ml.classification.DecisionTreeClassifier
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.apache.spark.storage.StorageLevel
import java.nio.file.{Files, Paths}

// CICIDS2017-GraphX-v1. Run one variant at a time on the local machine.
object DecisionTreeTrainer {
  def main(args: Array[String]): Unit = {
    require(args.isEmpty || args.toList == List("--weighted"),
      "Usage: ids.ml.DecisionTreeTrainer [--weighted]")
    val weighted = args.contains("--weighted")
    val variant = if (weighted) "weighted" else "unweighted"
    val modelPath = s"models/decision_tree_candidates/$variant"
    val reportPath = s"results/evaluation/decision_tree/$variant"
    Seq(modelPath, reportPath).foreach { path =>
      require(!Files.exists(Paths.get(path)), s"Existing output: $path. Archive it before rerunning.")
    }

    val spark = SparkSession.builder()
      .appName(s"IDS Decision Tree - $variant")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try {
      val train = spark.read.parquet(ProjectConfig.TRAIN_DATA_PATH)
      val validation = spark.read.parquet(ProjectConfig.VALIDATION_DATA_PATH)
      val preprocessing = PipelineModel.load("models/feature_preprocessing")
      val features = ProjectConfig.FEATURES_COL
      val label = ProjectConfig.LABEL_COL
      val prepared = preprocessing.transform(train).select(features, label)
      val training = if (weighted) {
        ClassWeights.applyWeights(prepared, ClassWeights.compute(train))
      } else prepared

      val estimator = new DecisionTreeClassifier()
        .setFeaturesCol(features)
        .setLabelCol(label)
        .setPredictionCol("prediction")
        .setProbabilityCol("probability")
        .setRawPredictionCol("rawPrediction")
        .setSeed(ProjectConfig.RANDOM_SEED)
        .setImpurity("gini")
        .setMaxDepth(8)
        .setMaxBins(32)
        .setMinInstancesPerNode(10)
        .setMaxMemoryInMB(128)
      if (weighted) estimator.setWeightCol("class_weight")

      println(s"Training decision_tree_$variant with seed ${estimator.getSeed}")
      val start = System.nanoTime()
      val tree = estimator.fit(training)
      val trainingMs = (System.nanoTime() - start) / 1000000L
      require(tree.numFeatures == 68 && tree.numClasses == 2,
        s"Unexpected tree dimensions: ${tree.numFeatures} features, ${tree.numClasses} classes")
      println(s"Depth: ${tree.depth}, nodes: ${tree.numNodes}, features: ${tree.numFeatures}")

      // All stages are already fitted transformers. No preprocessing is learned again.
      val stages: Array[PipelineStage] = preprocessing.stages.map(s => s: PipelineStage) ++ Array[PipelineStage](tree)
      val pipeline = new Pipeline().setStages(stages).fit(train)
      val inferenceStart = System.nanoTime()
      val predictions = pipeline.transform(validation)
        .select(label, "prediction", "rawPrediction", "probability")
        .persist(StorageLevel.DISK_ONLY)
      try {
        val count = predictions.count()
        val inferenceMs = (System.nanoTime() - inferenceStart) / 1000000L
        require(count == 393150L, s"Unexpected validation size: $count")
        println(s"Validation predictions: $count")

        // Spark trees expose leaf counts as rawPrediction. For ROC/PR ranking,
        // pass the normalized class probabilities to the shared evaluator only.
        val evaluation = predictions.withColumn("rawPrediction", col("probability"))
        val result = ModelEvaluator.evaluate(evaluation, s"decision_tree_$variant",
          "validation", trainingMs, inferenceMs)
        ModelEvaluator.printResult(result)
        pipeline.write.save(modelPath)
        val loaded = PipelineModel.load(modelPath)
        val sample = validation.drop("label", label, "class_weight").limit(5).cache()
        try {
          def score(model: PipelineModel) =
            model.transform(sample).select("prediction", "probability").collect()
          val before = score(pipeline)
          val after = score(loaded)
          require(before.length == 5 && before.sameElements(after),
            "Reloaded pipeline produced different predictions")
          println("Reload and inference without labels: SUCCESS")
        } finally sample.unpersist()
        ModelEvaluator.exportResults(Seq(result), reportPath, spark)
        println(s"Pipeline: $modelPath")
        println(s"Validation report: $reportPath")
        println(s"DECISION TREE $variant: SUCCESS")
      } finally predictions.unpersist()
    } finally spark.stop()
  }
}
