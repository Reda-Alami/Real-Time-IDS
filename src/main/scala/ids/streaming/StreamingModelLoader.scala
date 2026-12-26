
package ids.streaming

import ids.common.{EventSchema, ModelContract}

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.sql.SparkSession

import org.json4s.DefaultFormats
import org.json4s.jackson.Serialization.read

import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

object StreamingModelLoader {

  case class LoadedModel(
                          pipeline: PipelineModel,
                          manifest: ModelContract.ModelManifest
                        )

  def load(
            spark: SparkSession,
            modelPath: String = ModelContract.BEST_MODEL_PATH
          ): LoadedModel = {

    println("====================================")
    println("IDS - STREAMING MODEL LOADER")
    println("====================================")

    println(s"Model path: $modelPath")

    // 1. Verify the local model and manifest.

    val path = Paths.get(modelPath)

    val manifestPath =
      path.resolve("manifest.json")

    require(
      Files.isDirectory(path),
      s"Model directory not found: $modelPath"
    )

    require(
      Files.isRegularFile(manifestPath),
      s"Manifest not found: $manifestPath"
    )

    // 2. Load the manifest.

    implicit val formats: DefaultFormats.type =
      DefaultFormats

    val manifestJson = new String(
      Files.readAllBytes(manifestPath),
      StandardCharsets.UTF_8
    )

    val manifest =
      read[ModelContract.ModelManifest](manifestJson)

    ModelContract.validateManifest(manifest)

    println("Manifest validation: SUCCESS")

    require(
      manifest.spark_version == spark.version,
      s"Spark version mismatch: " +
        s"model=${manifest.spark_version}, " +
        s"runtime=${spark.version}"
    )

    println("Spark version compatibility: SUCCESS")

    // 3. Load the trained pipeline.

    val pipeline = PipelineModel.load(modelPath)

    println("Pipeline loading: SUCCESS")

    // 4. Verify feature configuration.

    val assembler = pipeline.stages.collectFirst {
      case stage: VectorAssembler => stage
    }.getOrElse {
      throw new IllegalStateException(
        "VectorAssembler not found in pipeline"
      )
    }

    val pipelineFeatures = assembler
      .getInputCols
      .map(_.stripSuffix("_imputed"))
      .toSeq

    require(
      pipelineFeatures == manifest.feature_columns,
      "Pipeline and manifest feature order mismatch"
    )

    require(
      pipelineFeatures.size == manifest.feature_count,
      "Feature count mismatch"
    )

    require(
      pipelineFeatures.forall(
        EventSchema.SCHEMA.fieldNames.contains
      ),
      "Some model features are missing from EventSchema"
    )

    println("Feature configuration: SUCCESS")

    // 5. Check compatibility with label-free events.

    val outputSchema =
      pipeline.transformSchema(EventSchema.SCHEMA)

    val requiredOutputs = Seq(
      ModelContract.PREDICTION_COL,
      ModelContract.PROBABILITY_COL
    )

    require(
      requiredOutputs.forall(
        outputSchema.fieldNames.contains
      ),
      "Required ML output columns are missing"
    )

    println("Streaming schema compatibility: SUCCESS")

    // 6. Model summary.

    println("========== LOADED MODEL ==========")
    println(s"Model: ${manifest.model_name}")
    println(s"Version: ${manifest.model_version}")
    println(s"Dataset: ${manifest.dataset_version}")
    println(s"Features: ${manifest.feature_count}")
    println(s"Pipeline stages: ${pipeline.stages.length}")
    println(s"Threshold: ${manifest.decision_threshold}")

    manifest.validation_metrics
      .get("attack_f1")
      .foreach { f1 =>
        println(f"Validation F1: ${f1 * 100}%.4f%%")
      }

    println("====================================")
    println("STREAMING MODEL READY")
    println("====================================")

    LoadedModel(
      pipeline,
      manifest
    )
  }
}
