
package ids.streaming

import ids.common.{EventSchema, ModelContract}
import ids.config.ProjectConfig

import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object StreamingModelLoaderTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Streaming Model Loader Test")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      val modelPath = args.headOption.getOrElse(
        ModelContract.modelPath(
          ModelContract.RANDOM_FOREST
        )
      )

      val loaded = StreamingModelLoader.load(
        spark,
        modelPath
      )

      println("========== LABEL-FREE INFERENCE TEST ==========")

      // Use validation data only.
      // Select flow features without ground-truth labels.

      val sample = spark.read
        .parquet(ProjectConfig.VALIDATION_DATA_PATH)
        .limit(100)
        .select(
          EventSchema.FEATURE_FIELDS
            .map(field => col(field.name)): _*
        )

      require(
        !sample.columns.contains("binary_label")
      )

      require(
        !sample.columns.contains("label")
      )

      val predictions = loaded.pipeline
        .transform(sample)
        .select(
          col("prediction"),
          vector_to_array(col("probability"))
            .getItem(1)
            .as("attack_probability")
        )
        .cache()

      try {

        require(predictions.count() == 100L)

        val invalidPredictions =
          predictions.filter(
            col("prediction").isNull ||
              !col("prediction").isin(0.0, 1.0) ||
              col("attack_probability").isNull ||
              isnan(col("attack_probability")) ||
              col("attack_probability") < 0.0 ||
              col("attack_probability") > 1.0
          ).count()

        require(
          invalidPredictions == 0L,
          "Invalid predictions detected"
        )

        val threshold =
          loaded.manifest.decision_threshold

        val thresholdMismatches =
          predictions
            .withColumn(
              "expected_prediction",
              when(
                col("attack_probability") > threshold,
                1.0
              ).otherwise(0.0)
            )
            .filter(
              col("prediction") =!=
                col("expected_prediction")
            )
            .count()

        require(
          thresholdMismatches == 0L,
          "Model decisions do not match manifest threshold"
        )

        val classified = predictions.withColumn(
          "predicted_class",
          when(
            col("prediction") === 1.0,
            "ATTACK"
          ).otherwise("BENIGN")
        )

        classified.show(10, false)

        println("========== CLASS DISTRIBUTION ==========")

        classified
          .groupBy("predicted_class")
          .count()
          .show(false)

        println("Input records: 100")
        println("Prediction records: 100")
        println(s"Invalid predictions: $invalidPredictions")
        println(s"Threshold mismatches: $thresholdMismatches")

        println("Inference without labels: SUCCESS")

        println("====================================")
        println("ALL STREAMING MODEL LOADER TESTS PASSED")
        println("====================================")

      } finally {

        predictions.unpersist(blocking = true)
      }

    } finally {

      spark.stop()
    }
  }
}
