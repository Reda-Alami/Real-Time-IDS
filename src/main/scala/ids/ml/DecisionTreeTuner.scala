package ids.ml

import ids.config.ProjectConfig
import java.nio.file.{Files, Paths, StandardCopyOption}
import java.util.Arrays
import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.ml.classification.DecisionTreeClassifier
import org.apache.spark.sql.functions._
import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel

/** Local, sequential validation on CICIDS2017-GraphX-v1. Run one process at a time. */
object DecisionTreeTuner {
  private case class Trial(depth: Int, bins: Int, minimum: Int, impurity: String, weighted: Boolean) {
    val variant = if (weighted) "weighted" else "unweighted"
    val id = s"dt_${variant}_d${depth}_b${bins}_m${minimum}_$impurity"
    def baseline: Boolean = depth == 8 && bins == 32 && minimum == 10 && impurity == "gini"
  }

  private val grid = for {
    depth <- Vector(5, 8, 10, 12, 15)
    bins <- Vector(32, 64)
    minimum <- Vector(1, 5, 10)
    impurity <- Vector("gini", "entropy")
    weighted <- Vector(false, true)
  } yield Trial(depth, bins, minimum, impurity, weighted)

  private val pilot = grid.filter(t => t.bins == 32 && t.minimum == 10 &&
    ((t.impurity == "gini" && Set(8, 10, 12).contains(t.depth)) ||
     (t.impurity == "entropy" && t.depth == 8)))

  def main(args: Array[String]): Unit = {
    val mode = args.toList match {
      case Nil => "pilot"
      case List("--full") => "full"
      case List("--plan") => "plan"
      case _ => sys.error("Usage: ids.ml.DecisionTreeTuner [--plan | --full]")
    }
    require(grid.map(_.id).distinct.size == 120 && pilot.size == 8)
    val trials = if (mode == "full") grid else pilot
    val root = Paths.get("runtime", "decision_tree_tuning_v1")
    def folder(t: Trial) = root.resolve(t.id)
    def report(t: Trial): String =
      if (t.baseline) s"results/evaluation/decision_tree/${t.variant}"
      else folder(t).resolve("metrics").toString

    val reference = Paths.get("results/quality/reproducibility/reference.tsv")
    val local = Paths.get("runtime/dataset_fingerprints.tsv")
    require(Arrays.equals(Files.readAllBytes(reference), Files.readAllBytes(local)),
      "Fingerprint reports differ. Run the dataset verification.")
    require(ProjectConfig.RANDOM_SEED == 42L)
    def completed(t: Trial): Boolean = {
      if (t.baseline) {
        require(Files.isDirectory(Paths.get(report(t))), s"Missing baseline: ${report(t)}")
        true
      } else {
        val done = Files.isRegularFile(folder(t).resolve("READY"))
        require(done || !Files.exists(folder(t)), s"Inspect incomplete folder: ${folder(t)}")
        done
      }
    }
    val pending = trials.filterNot(completed)
    println(s"Candidates: ${trials.size}, pending: ${pending.size}")
    pending.foreach(t => println(s"Planned: ${t.id}"))
    if (mode == "plan") return

    Files.createDirectories(root)
    val spark = SparkSession.builder().appName("IDS Decision Tree Tuning")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val label = ProjectConfig.LABEL_COL
      val features = ProjectConfig.FEATURES_COL
      val train = spark.read.parquet(ProjectConfig.TRAIN_DATA_PATH)
      val validation = spark.read.parquet(ProjectConfig.VALIDATION_DATA_PATH)
      val prep = PipelineModel.load("models/feature_preprocessing")
      val prepared = prep.transform(train).select(features, label)
      lazy val weights = ClassWeights.compute(train)

      pending.zipWithIndex.foreach { case (t, index) =>
        println(s"[${index + 1}/${pending.size}] Training ${t.id}")
        val dt = new DecisionTreeClassifier()
          .setFeaturesCol(features).setLabelCol(label)
          .setSeed(ProjectConfig.RANDOM_SEED).setMaxMemoryInMB(128)
          .setImpurity(t.impurity).setMaxDepth(t.depth).setMaxBins(t.bins)
          .setMinInstancesPerNode(t.minimum)
        val input = if (t.weighted) {
          dt.setWeightCol("class_weight")
          ClassWeights.applyWeights(prepared, weights)
        } else prepared
        val start = System.nanoTime()
        val tree = dt.fit(input)
        val trainMs = (System.nanoTime() - start) / 1000000L
        require(tree.numFeatures == 68 && tree.numClasses == 2)
        val stages = prep.stages.map(s => s: PipelineStage) ++ Array[PipelineStage](tree)
        val pipeline = new Pipeline().setStages(stages).fit(train)
        val tick = System.nanoTime()
        val predictions = pipeline.transform(validation)
          .select(label, "prediction", "rawPrediction", "probability")
          .persist(StorageLevel.DISK_ONLY)
        try {
          val n = predictions.count()
          val predictMs = (System.nanoTime() - tick) / 1000000L
          require(n == 393150L, s"Validation count: $n")
          val scores = predictions.withColumn("rawPrediction", col("probability"))
          val result = ModelEvaluator.evaluate(scores, t.id, "validation", trainMs, predictMs)
          ModelEvaluator.printResult(result)
          // Publish a trial only after both its pipeline and its report are usable.
          val tmp = Files.createTempDirectory(root, ".pending-")
          val path = tmp.resolve("pipeline").toString
          pipeline.write.save(path)
          val sample = validation.drop(label, "label", "class_weight").limit(5).cache()
          try {
            def score(m: PipelineModel) = m.transform(sample)
              .select("prediction", "probability").collect()
            val before = score(pipeline)
            require(before.length == 5 && before.sameElements(score(PipelineModel.load(path))),
              "Pipeline reload failed")
          } finally sample.unpersist()
          ModelEvaluator.exportResults(Seq(result), tmp.resolve("metrics").toString, spark)
          Files.createFile(tmp.resolve("READY"))
          Files.move(tmp, folder(t), StandardCopyOption.ATOMIC_MOVE)
          println(s"Saved: ${folder(t)}")
        } finally predictions.unpersist(blocking = true)
      }

      val paths = trials.map(t => report(t) + "/part-*.csv")
      val rows = spark.read.option("header", "true").option("inferSchema", "true")
        .csv(paths: _*).cache()
      try {
        val names = trials.map(t => if (t.baseline) s"decision_tree_${t.variant}" else t.id).toSet
        require(rows.count() == trials.size &&
          rows.select("model_name").collect().map(_.getString(0)).toSet == names &&
          rows.filter(col("dataset_name") === "validation" && col("total_records") === 393150L).count() == trials.size,
          "Missing, duplicated or incompatible evaluation reports")
        val ranking = rows.orderBy(desc("attack_f1"), asc("false_positive_rate"), asc("model_name"))
        val output = s"results/evaluation/decision_tree_tuning/$mode"
        ranking.coalesce(1).write.mode("overwrite").option("header", "true").csv(output)
        println("VALIDATION RANKING")
        ranking.select("model_name", "attack_f1", "attack_recall", "attack_precision",
          "false_positive_rate", "false_negative", "false_positive").show(10, false)
        println(s"Ranking: $output")
      } finally rows.unpersist()
    } finally spark.stop()
  }
}
