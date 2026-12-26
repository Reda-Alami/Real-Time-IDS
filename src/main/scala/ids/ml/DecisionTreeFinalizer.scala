package ids.ml

import java.nio.file.{Files, Paths}
import java.time.Instant
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import ids.common.ModelContract
import ids.config.ProjectConfig
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.classification.DecisionTreeClassificationModel
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/** Freeze the selected CICIDS2017 v1 candidate without fitting or reading Test. */
object DecisionTreeFinalizer {
  private val id = "dt_unweighted_d15_b64_m5_entropy"
  private val source = "runtime/decision_tree_tuning_v1/" + id + "/pipeline"

  def main(args: Array[String]): Unit = {
    require(args.isEmpty)
    val target = Paths.get(ModelContract.modelPath(ModelContract.DECISION_TREE)).toAbsolutePath
    require(!Files.exists(target), "Refusing to overwrite " + target)
    require(Files.isDirectory(Paths.get(source)), "Missing trained pipeline: " + source)
    val spark = SparkSession.builder().appName("IDS Decision Tree Finalization")
      .master(ProjectConfig.SPARK_MASTER).config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      def csv(path: String) = spark.read.option("header", "true").csv(path)
      val winner = csv("results/evaluation/decision_tree_thresholds_v1")
        .filter(col("shared_grid").cast("boolean"))
        .orderBy(col("attack_f1").cast("double").desc,
          col("false_positive_rate").cast("double").asc,
          abs(col("threshold").cast("double") - 0.5), col("model")).first()
      require(winner.getAs[String]("model") == id && winner.getAs[String]("threshold").toDouble == 0.5,
        "The shared-grid winner changed. Review selection before publishing.")
      val expected = Seq("tp","tn","fp","fn").map(k => winner.getAs[String](k).toLong)
      require(expected == Seq(77631L,314955L,356L,208L), "Unexpected validation reference")
      val features = csv("results/quality/selected_features")
        .orderBy(col("position").cast("int")).collect().toVector
      require(features.size == 68 && features.indices.forall(i => features(i).getAs[String]("position").toInt == i))
      val raw = features.map(_.getAs[String]("original_feature"))
      val inputs = features.map(_.getAs[String]("assembler_input"))
      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      val metadata = spark.read.textFile(source + "/metadata").first()
      val savedAt = mapper.readTree(metadata).get("timestamp").asLong()
      Files.createDirectories(target.getParent)
      val temp = Files.createTempDirectory(target.getParent, ".dt-")
      println("Staging directory: " + temp)
      val staged = temp.resolve("decision_tree")
      PipelineModel.load(source).write.save(staged.toUri.toString)
      val pipeline = PipelineModel.load(staged.toUri.toString)
      val tree = pipeline.stages.last.asInstanceOf[DecisionTreeClassificationModel]
      require(tree.numFeatures == 68 && tree.numClasses == 2 && tree.getMaxDepth == 15 &&
        tree.getMaxBins == 64 && tree.getMinInstancesPerNode == 5 && tree.getImpurity == "entropy" &&
        tree.getSeed == ModelContract.RANDOM_SEED && tree.get(tree.weightCol).forall(_.isEmpty), "Unexpected tree")
      val assemblers = pipeline.stages.collect { case a: VectorAssembler => a }
      require(assemblers.exists(a => a.getOutputCol == tree.getFeaturesCol &&
        a.getInputCols.toVector == inputs), "Feature order mismatch")
      val validation = spark.read.parquet(ProjectConfig.VALIDATION_DATA_PATH)
      val sample = validation.drop("label", "binary_label").limit(10)
      require(pipeline.transform(sample).select("prediction","probability").collect().length == 10)
      val start = System.nanoTime()
      val scored = pipeline.transform(validation).select("binary_label","prediction","probability")
        .withColumn("score",vector_to_array(col("probability")).getItem(1))
        .persist(StorageLevel.DISK_ONLY)
      try {
        require(scored.count() == 393150L)
        val ms = (System.nanoTime() - start) / 1000000L
        val p = col("prediction")
        val y = col("binary_label")
        val score = col("score")
        val valid = score.between(0.0,1.0) && (p === when(score > 0.5,1.0).otherwise(0.0))
        def cell(label: Double, pred: Double) =
          sum(when(valid && (y === label) && (p === pred),1L).otherwise(0L))
        val counts = scored.agg(cell(1,1),cell(0,0),cell(0,1),cell(1,0)).first()
        require(expected.indices.forall(i => counts.getLong(i) == expected(i)), "Reloaded predictions differ")
        val result = ModelEvaluator.evaluate(scored.drop("score").withColumn("rawPrediction",col("probability")),
          ModelContract.DECISION_TREE, "validation", 0L, ms)
        ModelEvaluator.printResult(result)
        val metrics = Seq("accuracy","attack_precision","attack_recall","attack_f1",
          "false_positive_rate","false_negative_rate").map(k => k -> winner.getAs[String](k).toDouble).toMap
        val manifest = ModelContract.ModelManifest(
          model_name = ModelContract.DECISION_TREE, model_version = "1.0.0",
          schema_version = ModelContract.SCHEMA_VERSION, spark_version = spark.version,
          feature_columns = raw, feature_count = raw.size,
          label_mapping = Map("BENIGN" -> 0.0, "ATTACK" -> 1.0),
          hyperparameters = Map("maxDepth" -> "15", "maxBins" -> "64",
            "minInstancesPerNode" -> "5", "impurity" -> "entropy", "weighted" -> "false",
            "seed" -> tree.getSeed.toString),
          // Original Spark save timestamp is the available approximation of training time.
          training_date = Instant.ofEpochMilli(savedAt).toString, validation_metrics = metrics,
          decision_threshold = 0.5, dataset_version = "CICIDS2017-GraphX-v1")
        ModelContract.validateManifest(manifest)
        val file = staged.resolve("manifest.json").toFile
        mapper.writerWithDefaultPrettyPrinter().writeValue(file, manifest)
        ModelContract.validateManifest(mapper.readValue(file, classOf[ModelContract.ModelManifest]))
        Files.move(staged,target)
        Files.delete(temp)
        println("DECISION TREE FINALIZATION: SUCCESS")
        println("Pipeline: " + target)
        println("Manifest: " + target.resolve("manifest.json"))
      } finally scored.unpersist(blocking = true)
    } finally spark.stop()
  }
}
