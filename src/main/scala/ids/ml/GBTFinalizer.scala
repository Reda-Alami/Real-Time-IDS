package ids.ml

import java.nio.file.{Files, Paths}
import java.time.Instant
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import ids.common.ModelContract
import ids.config.ProjectConfig
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.classification.GBTClassificationModel
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/** Freeze the selected CICIDS2017 v1 candidate without fitting or reading Test. */
object GBTFinalizer {
  private val id = "gbt_unweighted_d6_i20_b64_lr20"
  private val candidate = Paths.get("runtime/gbt_tuning_v1", id).toAbsolutePath
  private val source = candidate.resolve("pipeline")
  private val report = "results/evaluation/gbt_tuning_v1/full/best_thresholds.csv"

  def main(args: Array[String]): Unit = {
    require(args.isEmpty)
    val target = Paths.get(ModelContract.modelPath(ModelContract.GRADIENT_BOOSTED_TREES)).toAbsolutePath
    require(!Files.exists(target), "Refusing to overwrite " + target)
    require(Files.isDirectory(source), "Missing trained pipeline: " + source)
    val spark = SparkSession.builder().appName("IDS GBT Finalization")
      .master(ProjectConfig.SPARK_MASTER).config("spark.sql.shuffle.partitions", "8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      def csv(path: String) = spark.read.option("header", "true").csv(Paths.get(path).toAbsolutePath.toUri.toString)
      val ranking = csv(report)
      require(ranking.count() == 10L && ranking.select("model_name").distinct().count() == 10L,
        "Expected the ten candidates of the completed v1 grid")
      val winner = ranking.orderBy(col("attack_f1").cast("double").desc,
        col("false_positive_rate").cast("double").asc,
        abs(col("threshold").cast("double") - 0.5), col("threshold").cast("double"),
        col("model_name")).first()
      require(winner.getAs[String]("model_name") == id && winner.getAs[String]("threshold").toDouble == 0.5,
        "The v1 winner or threshold changed. Review the selection before publishing.")
      println("Selected " + id + " at threshold 0.5")
      val expected = Seq("tp","tn","fp","fn").map(k => winner.getAs[String](k).toLong)
      require(expected == Seq(77122L,314680L,631L,717L), "Unexpected validation reference")
      val features = csv("results/quality/selected_features")
        .orderBy(col("position").cast("int")).collect().toVector
      require(features.size == 68 && features.indices.forall(i => features(i).getAs[String]("position").toInt == i))
      val raw = features.map(_.getAs[String]("original_feature"))
      val inputs = features.map(_.getAs[String]("assembler_input"))
      val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
      val metadata = spark.read.textFile(source.resolve("metadata").toUri.toString).first()
      val savedAt = mapper.readTree(metadata).get("timestamp").asLong()
      Files.createDirectories(target.getParent)
      val temp = Files.createTempDirectory(target.getParent, ".gbt-")
      println("Staging directory: " + temp)
      val staged = temp.resolve(ModelContract.GRADIENT_BOOSTED_TREES)
      PipelineModel.load(source.toUri.toString).write.save(staged.toUri.toString)
      val pipeline = PipelineModel.load(staged.toUri.toString)
      val tree = pipeline.stages.last.asInstanceOf[GBTClassificationModel]
      val params = tree.extractParamMap().toSeq.map(pair => pair.param.name -> pair.value.toString).toMap
      val settings = Map("maxDepth" -> "6", "maxBins" -> "64", "maxIter" -> "20",
        "minInstancesPerNode" -> "5", "stepSize" -> "0.2", "subsamplingRate" -> "1.0",
        "seed" -> ModelContract.RANDOM_SEED.toString)
      settings.foreach { case (key,value) =>
        require(params.get(key).contains(value), "Unexpected GBT parameter " + key + " = " + params.get(key))
      }
      require(tree.numFeatures == 68 && tree.trees.length == 20 && params.get("weightCol").forall(_.isEmpty),
        "Expected 20 trees, 68 features and no class weighting")
      require(tree.treeWeights.head == 1.0 && tree.treeWeights.tail.forall(w => math.abs(w-0.2) < 1e-12),
        "Unexpected boosting weights")
      val assemblers = pipeline.stages.collect { case a: VectorAssembler => a }
      require(assemblers.exists(a => a.getOutputCol == tree.getFeaturesCol &&
        a.getInputCols.toVector == inputs), "Feature order mismatch")
      val validation = spark.read.parquet(ProjectConfig.VALIDATION_DATA_PATH)
      val sample = validation.drop("label", "binary_label").limit(10)
      require(pipeline.transform(sample).select("prediction","probability").collect().length == 10)
      println("Reload and inference without labels: SUCCESS")
      val start = System.nanoTime()
      val scored = pipeline.transform(validation).select("binary_label","prediction","probability","rawPrediction")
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
        val result = ModelEvaluator.evaluate(scored.drop("score"),
          ModelContract.GRADIENT_BOOSTED_TREES, "validation", 0L, ms)
        ModelEvaluator.printResult(result)
        val tp = counts.getLong(0).toDouble
        val tn = counts.getLong(1).toDouble
        val fp = counts.getLong(2).toDouble
        val fn = counts.getLong(3).toDouble
        val metrics = Map("accuracy" -> ((tp+tn)/(tp+tn+fp+fn)),
          "attack_precision" -> (tp/(tp+fp)), "attack_recall" -> (tp/(tp+fn)),
          "attack_f1" -> (2.0*tp/(2.0*tp+fp+fn)), "false_positive_rate" -> (fp/(tn+fp)),
          "false_negative_rate" -> (fn/(tp+fn)))
        metrics.foreach { case (key,value) =>
          require(math.abs(value - winner.getAs[String](key).toDouble) < 1e-10, "Metric mismatch: " + key)
        }
        val manifest = ModelContract.ModelManifest(
          model_name = ModelContract.GRADIENT_BOOSTED_TREES, model_version = "1.0.0",
          schema_version = ModelContract.SCHEMA_VERSION, spark_version = spark.version,
          feature_columns = raw, feature_count = raw.size,
          label_mapping = Map("BENIGN" -> 0.0, "ATTACK" -> 1.0),
          hyperparameters = settings + ("weighted" -> "false"),
          // Original Spark save timestamp is the available approximation of training time.
          training_date = Instant.ofEpochMilli(savedAt).toString, validation_metrics = metrics,
          decision_threshold = 0.5, dataset_version = "CICIDS2017-GraphX-v1")
        ModelContract.validateManifest(manifest)
        val file = staged.resolve("manifest.json").toFile
        mapper.writerWithDefaultPrettyPrinter().writeValue(file, manifest)
        val restored = mapper.readValue(file, classOf[ModelContract.ModelManifest])
        ModelContract.validateManifest(restored)
        require(restored == manifest, "Manifest round-trip mismatch")
        Files.move(staged,target)
        Files.delete(temp)
        println("GBT FINALIZATION: SUCCESS")
        println("Pipeline: " + target)
        println("Manifest: " + target.resolve("manifest.json"))
      } finally scored.unpersist(blocking = true)
    } finally spark.stop()
  }
}
