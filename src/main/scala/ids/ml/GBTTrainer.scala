package ids.ml

import java.nio.file.{Files, Paths}
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import ids.common.ModelContract
import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.ml.classification.GBTClassifier
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/** One local pilot per invocation. Run from the repository root. */
object GBTTrainer {
  def main(args: Array[String]): Unit = {
    require(args.length == 1 && Set("unweighted","weighted").contains(args.head),
      "Usage: runMain ids.ml.GBTTrainer unweighted|weighted")
    val mode = args.head
    val name = "gbt_" + mode + "_d4_i10_b32"
    def local(path: String): String = {
      val p = Paths.get(path).toAbsolutePath
      require(Files.isDirectory(p), "Missing directory: " + p)
      p.toUri.toString
    }
    val root = Paths.get("models/gbt_candidates").toAbsolutePath
    val destination = root.resolve(name)
    require(!Files.exists(destination), "Already saved: " + destination)
    val trainPath = local("data/processed/train")
    val validationPath = local("data/processed/validation")
    val preprocessingPath = local("models/feature_preprocessing")
    val spark = SparkSession.builder().appName("IDS GBT pilot " + mode)
      .master("local[2]").config("spark.sql.shuffle.partitions","8")
      .config("spark.default.parallelism","8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val prep = PipelineModel.load(preprocessingPath)
      val label = ModelContract.LABEL_COL
      val features = ModelContract.FEATURES_COL
      val expected = spark.read.option("header","true").csv(local("results/quality/selected_features"))
        .orderBy(col("position").cast("int")).select("assembler_input").collect().map(_.getString(0))
      require(expected.length == 68 && prep.stages.exists {
        case a: VectorAssembler => a.getOutputCol == features && a.getInputCols.sameElements(expected)
        case _ => false
      }, "Check the common preprocessing pipeline and selected feature order")
      val train = spark.read.parquet(trainPath)
      val validation = spark.read.parquet(validationPath)
      val weighted = mode == "weighted"
      val estimator = new GBTClassifier().setLabelCol(label).setFeaturesCol(features)
        .setSeed(ModelContract.RANDOM_SEED).setMaxDepth(4).setMaxIter(10)
        .setMaxBins(32).setMinInstancesPerNode(5).setStepSize(0.1)
        .setSubsamplingRate(1.0).setMaxMemoryInMB(128)
      val vectors = prep.transform(train).select(label, features)
      val input = if (weighted) {
        estimator.setWeightCol(ModelContract.WEIGHT_COL)
        ClassWeights.applyWeights(vectors, ClassWeights.compute(train.select(label)))
      } else vectors
      println("Training " + name + " on Train only")
      val start = System.nanoTime()
      val model = estimator.fit(input)
      val trainMs = (System.nanoTime() - start) / 1000000L
      require(model.numFeatures == 68 && model.trees.length == 10)
      // All stages are already fitted. Assemble the deployable pipeline without retraining.
      val stages: Array[PipelineStage] = (prep.stages.toSeq :+ model).toArray[PipelineStage]
      val pipeline = new Pipeline().setStages(stages).fit(train.limit(0))
      Files.createDirectories(root)
      val temp = Files.createTempDirectory(root, ".pilot-")
      println("Temporary output: " + temp)
      val path = temp.resolve("pipeline").toUri.toString
      pipeline.write.save(path)
      val loaded = PipelineModel.load(path)
      val sample = validation.drop("label","binary_label",label).limit(10).cache()
      try {
        def predict(p: PipelineModel) = p.transform(sample).select("prediction","probability").collect()
        val before = predict(pipeline)
        require(before.length == 10 && before.sameElements(predict(loaded)), "Reload mismatch")
      } finally sample.unpersist(blocking = true)
      println("Reload and inference without labels: SUCCESS")
      val t = System.nanoTime()
      val scored = loaded.transform(validation).select(label,"prediction","probability","rawPrediction")
        .persist(StorageLevel.DISK_ONLY)
      try {
        require(scored.count() == 393150L, "Unexpected validation size")
        val inferenceMs = (System.nanoTime() - t) / 1000000L
        val metrics = ModelEvaluator.evaluate(scored,name,"validation",trainMs,inferenceMs)
        ModelEvaluator.printResult(metrics)
        val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
        mapper.writerWithDefaultPrettyPrinter().writeValue(temp.resolve("validation.json").toFile,metrics)
      } finally scored.unpersist(blocking = true)
      Files.move(temp,destination)
      println("Candidate directory: " + destination)
      println("GBT " + mode + ": SUCCESS")
    } finally spark.stop()
  }
}
