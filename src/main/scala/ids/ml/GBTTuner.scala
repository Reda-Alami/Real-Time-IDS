package ids.ml

import ids.common.ModelContract
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.nio.charset.StandardCharsets.UTF_8
import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.ml.classification.{GBTClassifier, GBTClassificationModel}
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import scala.collection.JavaConverters._

/** Run sequentially from the repository root. Only Train and Validation are opened.
  * --plan, --pilots, --limit N (additional fits), --full
  * The saved pipeline keeps its native prediction. Apply the selected threshold
  * explicitly to probability(1) when evaluating or serving a tuned decision.
  */
object GBTTuner {
  private case class Config(depth: Int, iters: Int, bins: Int, rate: Int, weighted: Boolean) {
    val pilot: Boolean = depth == 4
    val name: String = "gbt_" + (if (weighted) "weighted" else "unweighted") +
      s"_d${depth}_i${iters}_b$bins" + (if (pilot) "" else s"_lr$rate")
    def folder: Path = root.resolve(name)
    def pipeline: Path = if (pilot) Paths.get("models/gbt_candidates", name, "pipeline").toAbsolutePath
                         else folder.resolve("pipeline")
    def done: Boolean = Files.isRegularFile(folder.resolve("thresholds.csv")) &&
      Files.isDirectory(pipeline.resolve("stages")) && Files.isDirectory(pipeline.resolve("metadata"))
  }
  private val root = Paths.get("runtime/gbt_tuning_v1").toAbsolutePath
  private val reports = Paths.get("results/evaluation/gbt_tuning_v1").toAbsolutePath
  private val grid = for {
    (d,i,b,r) <- Vector((4,10,32,10),(6,10,32,10),(6,20,32,10),(6,20,64,10),(6,20,64,20))
    w <- Vector(false,true)
  } yield Config(d,i,b,r,w)
  private val header = "model_name,threshold,tp,tn,fp,fn,accuracy,attack_precision,attack_recall,attack_f1,false_positive_rate,false_negative_rate"
  private def write(file: Path, lines: Seq[String]): Unit = {
    Files.createDirectories(file.getParent)
    val temp = Files.createTempFile(file.getParent, ".gbt-", ".tmp")
    Files.write(temp, (lines.mkString("\n") + "\n").getBytes(UTF_8))
    Files.move(temp,file,StandardCopyOption.REPLACE_EXISTING)
  }
  private def thresholds(scored: DataFrame, c: Config): Vector[String] = {
    // One histogram per partition. Index k is the number of thresholds strictly below p.
    val counts = scored.select(col(ModelContract.LABEL_COL),
      vector_to_array(col("probability")).getItem(1),col("prediction")).rdd.mapPartitions { rows =>
      val bins = Array.fill[Long](80)(0L)
      rows.foreach { row =>
        val y = row.getDouble(0)
        val p = row.getDouble(1)
        require((y == 0.0 || y == 1.0) && p >= 0.0 && p <= 1.0, "Invalid label or score")
        require(row.getDouble(2) == (if (p > 0.5) 1.0 else 0.0), "Unexpected native threshold")
        var k = 0
        while (k < 39 && p > (k + 1) / 40.0) k += 1
        bins(y.toInt * 40 + k) += 1L
      }
      Iterator.single(bins)
    }.reduce((a,b) => Array.tabulate(80)(i => a(i) + b(i)))
    val pos = counts.drop(40).sum
    val neg = counts.take(40).sum
    require(pos == 77839L && neg == 315311L, "Validation distribution changed")
    (1 to 39).toVector.map { i =>
      val tp = counts.drop(40+i).sum
      val fp = counts.slice(i,40).sum
      val tn = neg - fp
      val fn = pos - tp
      if (i == 20 && c.pilot) {
        val expected = if (c.weighted) (11737L,3308L) else (1887L,6007L)
        require((fp,fn) == expected, "Pilot does not reproduce the original validation result")
      }
      val precision = if (tp+fp == 0L) 0.0 else tp.toDouble/(tp+fp)
      Seq[Any](c.name,i/40.0,tp,tn,fp,fn,(tp+tn).toDouble/(pos+neg),
        precision,tp.toDouble/pos,2.0*tp/(2.0*tp+fp+fn),fp.toDouble/neg,fn.toDouble/pos).mkString(",")
    }
  }
  private def ranking(): Unit = {
    val rows = grid.filter(_.done).flatMap { c =>
      val lines = Files.readAllLines(c.folder.resolve("thresholds.csv"),UTF_8).asScala.toVector
      require(lines.size == 40 && lines.head == header && lines.tail.forall(_.startsWith(c.name + ",")))
      lines.tail
    }
    def key(line: String): (Double,Double,Double,Double,String) = {
      val a = line.split(",")
      (-a(9).toDouble,a(10).toDouble,math.abs(a(1).toDouble-0.5),a(1).toDouble,a(0))
    }
    if (rows.nonEmpty) {
      val best = rows.groupBy(_.takeWhile(_ != ',')).values.map(_.minBy(key)).toVector.sortBy(key)
      val base = rows.filter(_.split(",")(1) == "0.5").sortBy(key)
      val out = reports.resolve(if (best.size == grid.size) "full" else "partial")
      write(out.resolve("default.csv"),header +: base)
      write(out.resolve("best_thresholds.csv"),header +: best)
      write(out.resolve("thresholds.csv"),header +: rows)
      println("Completed " + best.size + "/" + grid.size + " | " + out)
      println(header)
      best.foreach(println)
    }
  }
  def main(args: Array[String]): Unit = {
    val limit = args.toList match {
      case List("--plan") =>
        grid.foreach(c => println((if (c.done) "DONE " else if (c.pilot) "RESCORE " else "FIT ") + c.name))
        println("Pending fits: " + grid.count(c => !c.pilot && !c.done))
        return
      case List("--pilots") => 0
      case List("--limit",n) if n.toInt > 0 => n.toInt
      case List("--full") => grid.size
      case _ => sys.error("Use --plan, --pilots, --limit N or --full")
    }
    val pending = grid.filterNot(_.done)
    val todo = pending.filter(_.pilot) ++ pending.filterNot(_.pilot).take(limit)
    if (todo.isEmpty) { ranking(); return }
    todo.foreach { c =>
      require(!Files.exists(c.folder),"Incomplete candidate, inspect " + c.folder)
      if (c.pilot) require(Files.isDirectory(c.pipeline),"Missing pilot " + c.pipeline)
    }
    Files.createDirectories(root)
    val spark = SparkSession.builder().appName("IDS GBT tuning").master("local[2]")
      .config("spark.sql.shuffle.partitions","8").config("spark.default.parallelism","8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      def uri(relative: String): String = Paths.get(relative).toAbsolutePath.toUri.toString
      val label = ModelContract.LABEL_COL
      val features = ModelContract.FEATURES_COL
      val validation = spark.read.parquet(uri("data/processed/validation"))
      val prep = PipelineModel.load(uri("models/feature_preprocessing"))
      val expected = spark.read.option("header","true").csv(uri("results/quality/selected_features"))
        .orderBy(col("position").cast("int")).select("assembler_input").collect().map(_.getString(0))
      def check(p: PipelineModel): Unit = require(expected.length == 68 && p.stages.exists {
        case a: VectorAssembler => a.getOutputCol == features && a.getInputCols.sameElements(expected)
        case _ => false
      }, "Feature order mismatch")
      check(prep)
      lazy val train = spark.read.parquet(uri("data/processed/train"))
      lazy val vectors = prep.transform(train).select(label,features)
      lazy val weights = ClassWeights.compute(train.select(label))
      todo.zipWithIndex.foreach { case (c,index) =>
        println(s"[${index+1}/${todo.size}] " + (if (c.pilot) "Rescoring " else "Training ") + c.name)
        val temp = Files.createTempDirectory(root,".pending-")
        val path = (if (c.pilot) c.pipeline else temp.resolve("pipeline")).toUri.toString
        val trainMs = if (c.pilot) 0L else {
          val est = new GBTClassifier().setLabelCol(label).setFeaturesCol(features)
            .setSeed(ModelContract.RANDOM_SEED).setMaxDepth(c.depth).setMaxIter(c.iters)
            .setMaxBins(c.bins).setMinInstancesPerNode(5).setStepSize(c.rate/100.0)
            .setSubsamplingRate(1.0).setMaxMemoryInMB(128)
          val input = if (c.weighted) {
            est.setWeightCol(ModelContract.WEIGHT_COL)
            ClassWeights.applyWeights(vectors,weights)
          } else vectors
          val start = System.nanoTime()
          val model = est.fit(input)
          val ms = (System.nanoTime()-start)/1000000L
          val stages = (prep.stages.toSeq :+ model).toArray[PipelineStage]
          new Pipeline().setStages(stages).fit(train.limit(0)).write.save(path)
          ms
        }
        val loaded = PipelineModel.load(path)
        check(loaded)
        val model = loaded.stages.last.asInstanceOf[GBTClassificationModel]
        require(model.numFeatures == 68 && model.trees.length == c.iters)
        require(loaded.transform(validation.drop("label",label).limit(10))
          .select("probability","prediction").collect().length == 10)
        val start = System.nanoTime()
        val scored = loaded.transform(validation).select(label,"prediction","probability","rawPrediction")
          .persist(StorageLevel.DISK_ONLY)
        try {
          require(scored.count() == 393150L)
          val ms = (System.nanoTime()-start)/1000000L
          val metrics = ModelEvaluator.evaluate(scored,c.name,"validation",trainMs,ms)
          ModelEvaluator.printResult(metrics)
          val lines = thresholds(scored,c)
          write(temp.resolve("thresholds.csv"),header +: lines)
          write(temp.resolve("timing.csv"),Seq("model_name,reused,fit_ms,inference_ms",
            Seq(c.name,c.pilot.toString,if (c.pilot) "" else trainMs.toString,ms.toString).mkString(",")))
        } finally scored.unpersist(blocking = true)
        Files.move(temp,c.folder)
        println("Saved: " + c.folder)
        ranking()
      }
    } finally spark.stop()
  }
}
