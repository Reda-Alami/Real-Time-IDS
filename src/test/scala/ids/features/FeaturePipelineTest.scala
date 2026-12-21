package ids.features

import ids.data.DatasetSplitter
import ids.common.ModelContract

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.feature.ImputerModel
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.ml.functions.vector_to_array

object FeaturePipelineTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Feature Pipeline Test")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "32")
      .config(
        "spark.sql.codegen.wholeStage",
        "false"
      )
      .getOrCreate()

    import spark.implicits._

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      val train = spark.read.parquet(
        DatasetSplitter.TrainPath
      )

      val validation = spark.read.parquet(
        DatasetSplitter.ValidationPath
      )

      // ======================================
      // 1. SELECT FEATURES FROM TRAIN
      // ======================================

      val selected =
        FeaturePipeline.selectFeatures(train)

      require(
        !selected.contains("binary_label"),
        "Target leakage detected"
      )

      require(
        !selected.contains("label"),
        "Original label leakage detected"
      )

      println("========== FEATURE CONFIGURATION ==========")

      println(
        s"Selected feature count: ${selected.size}"
      )

      println(
        s"Imputation strategy: median"
      )

      // ======================================
      // 2. FIT PREPROCESSING ON TRAIN
      // ======================================

      println(
        "Fitting feature pipeline on training data..."
      )

      val pipeline =
        FeaturePipeline.build(selected)

      val model = pipeline.fit(train)

      println("Feature pipeline training: SUCCESS")

      // ======================================
      // 3. DISPLAY LEARNED MEDIANS
      // ======================================

      val imputerModel = model.stages.collectFirst {

        case m: ImputerModel => m

      }.get

      println("========== LEARNED MEDIANS ==========")

      imputerModel.surrogateDF.show(false)

      // ======================================
      // 4. TRANSFORM VALIDATION DATA
      // ======================================

      val transformed =
        model.transform(validation)

      val vectors = transformed.select(

        vector_to_array(
          col(ModelContract.FEATURES_COL)
        ).as("vector_values")
      )

      val checked = vectors.withColumn(

        "invalid_vector",

        expr(
          """
            |exists(
            |  vector_values,
            |  x -> x IS NULL
            |       OR isnan(x)
            |       OR abs(x) = CAST('Infinity' AS DOUBLE)
            |)
            |""".stripMargin
        )
      )

      val summary = checked.agg(

        count(lit(1))
          .as("total_records"),

        min(size(col("vector_values")))
          .as("min_dimension"),

        max(size(col("vector_values")))
          .as("max_dimension"),

        sum(
          when(
            col("invalid_vector"),
            1L
          ).otherwise(0L)
        ).as("invalid_vectors")
      ).first()

      val total = summary.getAs[Long](
        "total_records"
      )

      val minDimension = summary.getAs[Int](
        "min_dimension"
      )

      val maxDimension = summary.getAs[Int](
        "max_dimension"
      )

      val invalid = summary.getAs[Long](
        "invalid_vectors"
      )

      println("========== VALIDATION RESULTS ==========")

      println(s"Transformed records: $total")
      println(s"Minimum dimension: $minDimension")
      println(s"Maximum dimension: $maxDimension")
      println(s"Invalid vectors: $invalid")

      require(
        total == 393150L,
        "Validation record count mismatch"
      )

      require(
        minDimension == selected.size,
        "Unexpected minimum feature dimension"
      )

      require(
        maxDimension == selected.size,
        "Unexpected maximum feature dimension"
      )

      require(
        invalid == 0L,
        "Invalid feature vectors detected"
      )

      // ======================================
      // 5. SAVE AND RELOAD PIPELINE
      // ======================================

      val modelPath =
        "models/feature_preprocessing"

      model.write
        .overwrite()
        .save(modelPath)

      val loaded =
        PipelineModel.load(modelPath)

      println("Pipeline save/reload: SUCCESS")

      // ======================================
      // 6. TEST WITHOUT TARGET LABELS
      // ======================================

      val inferenceInput = validation
        .drop("label", "binary_label")
        .limit(10)
        .withColumn(
          "flow_bytes_per_second",
          lit(Double.NaN)
        )
        .withColumn(
          "flow_packets_per_second",
          lit(Double.PositiveInfinity)
        )

      val inferenceOutput =
        loaded.transform(inferenceInput)

      val outputVectors = inferenceOutput
        .select(ModelContract.FEATURES_COL)
        .collect()

      require(
        outputVectors.length == 10,
        "Inference record count mismatch"
      )

      outputVectors.foreach { row =>

        val vector = row.getAs[Vector](0)

        require(
          vector.size == selected.size,
          "Inference dimension mismatch"
        )

        require(
          vector.toArray.forall { value =>

            !java.lang.Double.isNaN(value) &&
              !java.lang.Double.isInfinite(value)
          },
          "Invalid inference features"
        )
      }

      println("Inference without labels: SUCCESS")
      println("NaN and Infinity normalization: SUCCESS")

      // ======================================
      // 7. EXPORT FEATURE SELECTION REPORT
      // ======================================

      val report = selected.zipWithIndex
        .map { case (feature, index) =>

          (
            index,
            feature,
            FeaturePipeline
              .assemblerInputs(selected)(index)
          )
        }
        .toDF(
          "position",
          "original_feature",
          "assembler_input"
        )

      report.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("results/quality/selected_features")

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("ALL FEATURE PIPELINE TESTS PASSED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

    } finally {

      spark.stop()
    }
  }
}