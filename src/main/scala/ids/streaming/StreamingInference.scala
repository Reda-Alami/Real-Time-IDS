package ids.streaming

import ids.common.{
  EventSchema,
  ModelContract,
  PredictionSchema
}

import org.apache.spark.ml.functions.vector_to_array

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object StreamingInference {

  val ATTACK_PROBABILITY = "attack_probability"

  val PREDICTED_CLASS = "predicted_class"

  val PROCESSED_AT = "processed_at"

  val LATENCY_MS = "latency_ms"

  def predict(
               events: DataFrame,
               loadedModel: StreamingModelLoader.LoadedModel
             ): DataFrame = {

    val pipeline = loadedModel.pipeline

    val manifest = loadedModel.manifest

    val threshold = manifest.decision_threshold

    // ====================================
    // 1. INPUT VALIDATION
    // ====================================

    val requiredColumns =
      EventSchema.SCHEMA.fieldNames ++
        Array("kafka_timestamp")

    ModelContract.validateColumns(
      events,
      requiredColumns.toSeq
    )

    EventSchema.SCHEMA.fields.foreach { field =>

      require(
        events.schema(field.name).dataType == field.dataType,
        s"Invalid input type: ${field.name}"
      )
    }

    require(
      events.schema("kafka_timestamp").dataType == TimestampType,
      "Invalid Kafka timestamp type"
    )

    require(
      !events.columns.contains("label") &&
        !events.columns.contains("binary_label"),
      "Ground-truth leakage detected"
    )

    ModelContract.validateManifest(manifest)

    println("====================================")
    println("IDS - STREAMING INFERENCE")
    println("====================================")

    println(s"Model: ${manifest.model_name}")
    println(s"Version: ${manifest.model_version}")
    println(s"Features: ${manifest.feature_count}")
    println(s"Threshold: $threshold")
    println(s"Streaming input: ${events.isStreaming}")

    // ====================================
    // 2. APPLY TRAINED PIPELINE
    // ====================================

    val modelInput = events.select(
      requiredColumns.map(name => col(name)): _*
    )

    val transformed =
      pipeline.transform(modelInput)

    // ====================================
    // 3. EXTRACT ATTACK PROBABILITY
    // ====================================

    val scored = transformed.withColumn(

      ATTACK_PROBABILITY,

      vector_to_array(
        col(ModelContract.PROBABILITY_COL)
      ).getItem(1)
    )

    // ====================================
    // 4. VERIFY MODEL DECISION
    // ====================================

    val expectedPrediction = when(

      col(ATTACK_PROBABILITY) > lit(threshold),

      lit(ModelContract.ATTACK_LABEL)

    ).otherwise(
      lit(ModelContract.BENIGN_LABEL)
    )

    val validProbability =

      col(ATTACK_PROBABILITY).isNotNull &&
        !isnan(col(ATTACK_PROBABILITY)) &&
        col(ATTACK_PROBABILITY).between(0.0, 1.0)

    val validPrediction =

      col(ModelContract.PREDICTION_COL).isNotNull &&
        col(ModelContract.PREDICTION_COL).isin(
          ModelContract.BENIGN_LABEL,
          ModelContract.ATTACK_LABEL
        )

    val checked = scored.withColumn(

      ModelContract.PREDICTION_COL,

      when(
        validProbability &&
          validPrediction &&
          col(ModelContract.PREDICTION_COL) === expectedPrediction,

        col(ModelContract.PREDICTION_COL)

      ).otherwise(

        expr(
          "raise_error('Invalid ML prediction or threshold mismatch')"
        ).cast(DoubleType)
      )
    )

    // ====================================
    // 5. CLASS MAPPING
    // ====================================

    val classified = checked.withColumn(

      PREDICTED_CLASS,

      when(
        col(ModelContract.PREDICTION_COL) ===
          ModelContract.ATTACK_LABEL,

        lit(PredictionSchema.ATTACK_CLASS)

      ).otherwise(

        lit(PredictionSchema.BENIGN_CLASS)
      )
    )

    // ====================================
    // 6. MODEL TRACEABILITY
    // ====================================

    val enriched = classified

      .withColumn(
        "model_name",
        lit(manifest.model_name)
      )

      .withColumn(
        "model_version",
        lit(manifest.model_version)
      )

      .withColumn(
        PROCESSED_AT,
        current_timestamp()
      )

      .withColumn(
        LATENCY_MS,
        expr(
          "unix_millis(processed_at) - unix_millis(published_at)"
        )
      )

    // ====================================
    // 7. STANDARD OUTPUT SCHEMA
    // ====================================

    val predictions = enriched.select(

      PredictionSchema.PREDICTION_COLUMNS
        .map(name => col(name)): _*
    )

    PredictionSchema.SCHEMA.fields.foreach { field =>

      require(
        predictions.schema(field.name).dataType ==
          field.dataType,

        s"Invalid prediction output type: ${field.name}"
      )
    }

    require(
      predictions.isStreaming == events.isStreaming,
      "Streaming execution mode was not preserved"
    )

    println(
      s"Prediction columns: ${predictions.columns.length}"
    )

    println("Streaming inference configured: SUCCESS")

    predictions
  }
}