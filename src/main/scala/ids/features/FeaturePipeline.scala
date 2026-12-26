package ids.features

import ids.common.FeatureSchema
import ids.common.ModelContract

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

import org.apache.spark.ml.{Pipeline, PipelineStage}
import org.apache.spark.ml.feature.{
  Imputer,
  SQLTransformer,
  VectorAssembler
}

object FeaturePipeline {

  val BaselineFeatures: Array[String] =
    FeatureSchema.BASELINE_FEATURES.clone()

  val ImputationColumns: Array[String] =
    FeatureSchema.IMPUTATION_COLUMNS.clone()

  // ==========================================
  // 1. FEATURE SELECTION ON TRAIN ONLY
  // ==========================================

  def selectFeatures(
                      trainingDF: DataFrame
                    ): Seq[String] = {

    ModelContract.validateColumns(
      trainingDF,
      BaselineFeatures.toSeq
    )

    println("====================================")
    println("TRAINING FEATURE SELECTION")
    println("====================================")

    val selected = BaselineFeatures
      .grouped(12)
      .flatMap { batch =>

        val expressions = batch.flatMap { name =>

          Seq(
            min(col(name))
              .as(s"${name}_min"),

            max(col(name))
              .as(s"${name}_max")
          )
        }

        val statistics = trainingDF.agg(
          expressions.head,
          expressions.tail: _*
        ).first()

        batch.filter { name =>

          val minimum = Option(
            statistics.getAs[java.lang.Double](
              s"${name}_min"
            )
          )

          val maximum = Option(
            statistics.getAs[java.lang.Double](
              s"${name}_max"
            )
          )

          require(
            minimum.isDefined &&
              maximum.isDefined,
            s"Feature is entirely missing: $name"
          )

          minimum.get.doubleValue() !=
            maximum.get.doubleValue()
        }
      }
      .toVector

    val removed = BaselineFeatures
      .filterNot(selected.contains)

    require(
      selected.nonEmpty,
      "No usable features selected"
    )

    println(
      s"Initial features: ${BaselineFeatures.length}"
    )

    println(
      s"Selected features: ${selected.length}"
    )

    println(
      s"Removed constant features: ${removed.length}"
    )

    removed.foreach { name =>

      println(s"Removed: $name")
    }

    selected
  }

  // ==========================================
  // 2. NORMALIZE INVALID RATE VALUES
  // ==========================================

  def normalizationStage(): SQLTransformer = {

    val expressions = ImputationColumns.map { name =>

      s"""
         |CASE
         |  WHEN `$name` IS NULL
         |    OR isnan(`$name`)
         |    OR abs(`$name`) = CAST('Infinity' AS DOUBLE)
         |  THEN CAST(NULL AS DOUBLE)
         |  ELSE `$name`
         |END AS `${name}_normalized`
         |""".stripMargin.trim
    }

    val statement =
      s"SELECT *, ${expressions.mkString(", ")} FROM __THIS__"

    new SQLTransformer()
      .setStatement(statement)
  }

  // ==========================================
  // 3. MEDIAN IMPUTATION
  // ==========================================

  def imputationStage(): Imputer = {

    new Imputer()

      .setInputCols(
        ImputationColumns.map(
          _ + "_normalized"
        )
      )

      .setOutputCols(
        ImputationColumns.map(
          _ + "_imputed"
        )
      )

      .setStrategy("median")

      .setRelativeError(0.001)
  }

  // ==========================================
  // 4. VECTOR ASSEMBLY
  // ==========================================

  def assemblerInputs(
                       selectedFeatures: Seq[String]
                     ): Array[String] = {

    selectedFeatures.map { name =>

      if (ImputationColumns.contains(name))
        name + "_imputed"
      else
        name

    }.toArray
  }

  def assemblerStage(
                      selectedFeatures: Seq[String]
                    ): VectorAssembler = {

    require(
      selectedFeatures.nonEmpty,
      "Empty feature selection"
    )

    require(
      selectedFeatures.distinct.size ==
        selectedFeatures.size,
      "Duplicate features selected"
    )

    require(
      selectedFeatures.forall(
        BaselineFeatures.contains
      ),
      "Unexpected input feature"
    )

    new VectorAssembler()

      .setInputCols(
        assemblerInputs(selectedFeatures)
      )

      .setOutputCol(
        ModelContract.FEATURES_COL
      )

      .setHandleInvalid("error")
  }

  // ==========================================
  // 5. CREATE UNFITTED PIPELINE STAGES
  // ==========================================

  def stages(
              selectedFeatures: Seq[String]
            ): Array[PipelineStage] = {

    Array[PipelineStage](

      normalizationStage(),

      imputationStage(),

      assemblerStage(selectedFeatures)
    )
  }

  def build(
             selectedFeatures: Seq[String]
           ): Pipeline = {

    new Pipeline()
      .setStages(
        stages(selectedFeatures)
      )
  }
}