package ids.ml

import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.nio.charset.StandardCharsets.UTF_8
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import ids.common.ModelContract
import ids.common.ModelContract.ModelManifest
import ids.config.ProjectConfig
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import scala.sys.process.Process

/** Compare the four finalized validation manifests. This main never publishes a model. */
object ModelComparator {
  private[ml] val mapper = new ObjectMapper().registerModule(DefaultScalaModule)
  private val keys = Vector("accuracy","attack_precision","attack_recall","attack_f1","false_positive_rate")
  private val remote = Set(ModelContract.LOGISTIC_REGRESSION, ModelContract.RANDOM_FOREST)
  private[ml] def directory(name: String): Path =
    Paths.get(ModelContract.modelPath(name)).toAbsolutePath.normalize()
  private[ml] def read(text: String, name: String): ModelManifest = {
    val m = mapper.readValue(text, classOf[ModelManifest])
    ModelContract.validateManifest(m)
    require(m.model_name == name, "Wrong model in manifest for " + name)
    require(m.dataset_version == "CICIDS2017-GraphX-v1" && m.feature_count == 68,
      "Check dataset_version and feature_count for " + name)
    keys.foreach { k =>
      val v = m.validation_metrics.getOrElse(k,sys.error(name + " missing validation metric " + k))
      require(v >= 0.0 && v <= 1.0, name + " invalid metric " + k)
    }
    m
  }
  private[ml] def local(name: String): ModelManifest =
    read(new String(Files.readAllBytes(directory(name).resolve("manifest.json")),UTF_8),name)

  private[ml] def rank(args: Array[String]): Seq[ModelManifest] = {
    val revision = args.toList match {
      case Nil => None
      case List("--reda-ref",sha) if sha.matches("[a-fA-F0-9]{7,40}") =>
        Some(Process(Seq("git","rev-parse","--verify",sha+"^{commit}")).!!.trim)
      case _ => sys.error("Expected no arguments or --reda-ref <commit SHA>")
    }
    val list = ModelContract.SUPPORTED_MODELS.map { name =>
      if (remote.contains(name)) {
        val path = "results/evaluation/" + name + "/manifest.json"
        revision match {
          case Some(ref) => read(Process(Seq("git","show",ref+":"+path)).!!, name)
          case None if Files.isRegularFile(Paths.get(path)) =>
            read(new String(Files.readAllBytes(Paths.get(path)),UTF_8),name)
          case None => local(name)
        }
      } else local(name)
    }
    require(list.size == 4 && list.map(_.model_name).distinct.size == 4)
    val base = list.find(_.model_name == ModelContract.DECISION_TREE).get
    list.foreach { m =>
      require(m.feature_columns == base.feature_columns, "Feature order differs for " + m.model_name)
      require(m.spark_version == base.spark_version, "Spark version differs for " + m.model_name)
    }
    // The contract fixes the primary metric. Prefer lower FPR in case of exact ties.
    val sorted = list.sortBy(m => (-m.validation_metrics(ModelContract.PRIMARY_METRIC),
      m.validation_metrics("false_positive_rate"),m.model_name))
    val lines = (Vector("rank","model_name","threshold") ++ keys).mkString(",") +:
      sorted.zipWithIndex.map { case (m,i) =>
        (Vector((i+1).toString,m.model_name,m.decision_threshold.toString) ++
          keys.map(k => m.validation_metrics(k).toString)).mkString(",")
      }
    val out = Paths.get("results/evaluation/model_comparison/validation.csv")
    Files.createDirectories(out.getParent)
    val temp = Files.createTempFile(out.getParent,".ranking-", ".tmp")
    Files.write(temp,(lines.mkString("\n")+"\n").getBytes(UTF_8))
    Files.move(temp,out,StandardCopyOption.REPLACE_EXISTING)
    revision.foreach(ref => println("LR/RF manifest commit: " + ref))
    lines.foreach(println)
    println("Validation winner: " + sorted.head.model_name)
    println("Report: " + out)
    sorted
  }
  def main(args: Array[String]): Unit = { rank(args); () }
}

/** Explicit second step. Publish only a local pipeline matching the winning manifest. */
object BestModelSelector {
  def main(args: Array[String]): Unit = {
    val best = ModelComparator.rank(args).head
    val src = ModelComparator.directory(best.model_name)
    val dst = Paths.get(ModelContract.BEST_MODEL_PATH).toAbsolutePath.normalize()
    require(Files.isDirectory(src.resolve("stages")), "Obtain the winning pipeline first: " + src)
    require(ModelComparator.local(best.model_name) == best, "Local and ranked manifests differ")
    require(!Files.exists(dst) && !dst.startsWith(src), "Destination exists or is unsafe: " + dst)
    val spark = SparkSession.builder().appName("IDS model selection").master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions","8").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      Files.createDirectories(dst.getParent)
      val tmp = Files.createTempDirectory(dst.getParent,".ids-selection-")
      val staged = tmp.resolve("pipeline")
      println("Staging: " + tmp)
      PipelineModel.load(src.toUri.toString).write.save(staged.toUri.toString)
      val pipeline = PipelineModel.load(staged.toUri.toString)
      val expected = spark.read.option("header","true").csv(Paths.get("results/quality/selected_features")
        .toAbsolutePath.toUri.toString).orderBy(col("position").cast("int"))
        .select("original_feature","assembler_input").collect().toVector
      require(expected.map(_.getString(0)) == best.feature_columns, "Manifest input order mismatch")
      require(pipeline.stages.exists {
        case a: VectorAssembler => a.getInputCols.toVector == expected.map(_.getString(1))
        case _ => false
      }, "VectorAssembler input order mismatch")
      val data = spark.read.parquet(ProjectConfig.VALIDATION_DATA_PATH)
      val input = data.select(best.feature_columns.map(col): _*)
      require(pipeline.transform(input.limit(10)).select("prediction","probability").collect().length == 10)
      println("Inference without labels: SUCCESS")
      val scored = pipeline.transform(data)
        .select(col(ModelContract.LABEL_COL).as("y"),col("prediction").as("p"),
          vector_to_array(col("probability")).getItem(1).as("score"))
      val y = col("y")
      val p = col("p")
      val score = col("score")
      val valid = score.between(0.0,1.0) && (p === when(score > best.decision_threshold,1.0).otherwise(0.0))
      def cell(actual: Double, predicted: Double) =
        sum(when(valid && (y === actual) && (p === predicted),1L).otherwise(0L))
      val row = scored.agg(cell(1,1),cell(0,0),cell(0,1),cell(1,0),count(lit(1))).first()
      val tp = row.getLong(0)
      val tn = row.getLong(1)
      val fp = row.getLong(2)
      val fn = row.getLong(3)
      require(row.getLong(4)==393150L && tp+fn==77839L && tn+fp==315311L,
        "Unexpected validation data or prediction threshold mismatch")
      val metrics = Map("accuracy" -> ((tp+tn)/393150.0), "attack_precision" -> (tp.toDouble/(tp+fp)),
        "attack_recall" -> (tp.toDouble/(tp+fn)), "attack_f1" -> (2.0*tp/(2.0*tp+fp+fn)),
        "false_positive_rate" -> (fp.toDouble/(tn+fp)))
      metrics.foreach { case (k,v) =>
        require(math.abs(best.validation_metrics(k)-v) < 1e-9, "Validation mismatch for " + k)
      }
      println(s"Validation TP=$tp TN=$tn FP=$fp FN=$fn")
      Files.copy(src.resolve("manifest.json"),staged.resolve("manifest.json"))
      Files.write(staged.resolve("input_schema.json"), input.schema.prettyJson.getBytes(UTF_8))
      Files.move(staged,dst)
      Files.delete(tmp)
      println("BEST MODEL SAVED: " + dst)
    } finally spark.stop()
  }
}
