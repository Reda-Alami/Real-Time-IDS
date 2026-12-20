package ids.common

import ids.config.ProjectConfig

import org.apache.spark.sql.DataFrame
import org.apache.spark.ml.PipelineModel

object ModelContract {

  val LABEL_COL = ProjectConfig.LABEL_COL

  val FEATURES_COL = ProjectConfig.FEATURES_COL

  val PREDICTION_COL = ProjectConfig.PREDICTION_COL

  val PROBABILITY_COL = ProjectConfig.PROBABILITY_COL

  val RAW_PREDICTION_COL = "rawPrediction"

  val WEIGHT_COL = "class_weight"

  val BENIGN_LABEL = 0.0

  val ATTACK_LABEL = 1.0

  val SCHEMA_VERSION = "1.0"

  val PRIMARY_METRIC = "attack_f1"

  val RANDOM_SEED = ProjectConfig.RANDOM_SEED

  // Model names

  val LOGISTIC_REGRESSION = "logistic_regression"

  val RANDOM_FOREST = "random_forest"

  val DECISION_TREE = "decision_tree"

  val GRADIENT_BOOSTED_TREES = "gradient_boosted_trees"

  val SUPPORTED_MODELS: Seq[String] = Seq(
    LOGISTIC_REGRESSION,
    RANDOM_FOREST,
    DECISION_TREE,
    GRADIENT_BOOSTED_TREES
  )

  // Model storage

  def modelPath(modelName: String): String = {

    require(
      SUPPORTED_MODELS.contains(modelName),
      s"Unsupported model: $modelName"
    )

    s"${ProjectConfig.MODEL_PATH}/$modelName"
  }

  val BEST_MODEL_PATH: String =
    ProjectConfig.BEST_MODEL_PATH

  // Standard model manifest

  case class ModelManifest(

                            model_name: String,

                            model_version: String,

                            schema_version: String,

                            spark_version: String,

                            feature_columns: Seq[String],

                            feature_count: Int,

                            label_mapping: Map[String, Double],

                            hyperparameters: Map[String, String],

                            training_date: String,

                            validation_metrics: Map[String, Double],

                            decision_threshold: Double,

                            dataset_version: String
                          )

  // Standard interface for all trainers

  trait ModelTrainer {

    def modelName: String

    def train(
               trainingDF: DataFrame,
               validationDF: DataFrame
             ): PipelineModel
  }

  // Validate DataFrame columns

  def validateColumns(
                       df: DataFrame,
                       requiredColumns: Seq[String]
                     ): Unit = {

    val missing = requiredColumns.filterNot(
      df.columns.contains
    )

    require(
      missing.isEmpty,
      s"Missing columns: ${missing.mkString(", ")}"
    )
  }

  def validateManifest(
                        manifest: ModelManifest
                      ): Unit = {

    require(
      SUPPORTED_MODELS.contains(manifest.model_name)
    )

    require(
      manifest.schema_version == SCHEMA_VERSION
    )

    require(
      manifest.feature_count ==
        manifest.feature_columns.size
    )

    require(
      manifest.feature_count > 0
    )

    require(
      manifest.feature_columns.distinct.size ==
        manifest.feature_count
    )

    require(
      manifest.feature_columns.forall(
        FeatureSchema.ALL_NUMERIC_FEATURES.contains
      )
    )

    require(
      manifest.label_mapping == Map(
        "BENIGN" -> BENIGN_LABEL,
        "ATTACK" -> ATTACK_LABEL
      )
    )

    require(
      manifest.decision_threshold >= 0.0 &&
        manifest.decision_threshold <= 1.0
    )
  }

  def printSummary(): Unit = {

    println("====================================")
    println("IDS MODEL CONTRACT")
    println("====================================")

    println(s"Primary metric: $PRIMARY_METRIC")

    println(s"Random seed: $RANDOM_SEED")

    println(s"Label column: $LABEL_COL")

    println(s"Features column: $FEATURES_COL")

    println(s"Supported models: ${SUPPORTED_MODELS.size}")

    SUPPORTED_MODELS.foreach(println)

    println(s"Best model path: $BEST_MODEL_PATH")
  }
}