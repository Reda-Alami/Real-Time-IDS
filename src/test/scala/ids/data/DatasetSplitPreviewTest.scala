package ids.data

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object DatasetSplitPreviewTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Dataset Split Preview")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "64")
      .config("spark.sql.codegen.wholeStage", "false")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      val df = spark.read.parquet(
        CleanedDatasetExport.OutputPath
      )

      println("====================================")
      println("CICIDS2017 - DATASET SPLIT PREVIEW")
      println("====================================")

      val preview = DatasetSplitter.preview(df)
        .persist(StorageLevel.DISK_ONLY)

      val total = preview.count()

      require(
        total == 2830540L,
        "Unexpected deduplicated record count"
      )

      println(s"Records after deduplication: $total")
      println(s"Random seed: ${DatasetSplitter.Seed}")

      val summary = preview
        .groupBy("split")
        .agg(

          count(lit(1))
            .as("records"),

          sum(
            when(
              col("binary_label") === 0.0,
              1L
            ).otherwise(0L)
          ).as("benign_records"),

          sum(
            when(
              col("binary_label") === 1.0,
              1L
            ).otherwise(0L)
          ).as("attack_records"),

          countDistinct("label")
            .as("known_classes")

        ).withColumn(

          "split_percentage",

          round(
            col("records") * 100.0 / total,
            4
          )

        ).withColumn(

          "attack_percentage",

          round(
            col("attack_records") * 100.0 /
              col("records"),
            4
          )

        ).orderBy(
          desc("records")
        )

      println("========== SPLIT DISTRIBUTION ==========")

      summary.show(false)

      require(
        summary.count() == 3,
        "Expected three partitions"
      )

      val missingBinaryClasses = summary
        .filter(
          col("benign_records") === 0L ||
            col("attack_records") === 0L
        )
        .count()

      require(
        missingBinaryClasses == 0L,
        "A partition is missing a binary class"
      )

      // Detect identical feature groups crossing splits

      val featureOverlap = preview
        .groupBy("feature_group_id")
        .agg(
          countDistinct("split")
            .as("split_count")
        )
        .filter(
          col("split_count") > 1
        )
        .count()

      println("========== LEAKAGE AUDIT ==========")

      println(
        s"Feature groups crossing splits: $featureOverlap"
      )

      require(
        featureOverlap == 0L,
        "Feature leakage detected"
      )

      val componentOverlap = preview
        .groupBy("component_id")
        .agg(
          countDistinct("split").as("split_count")
        )
        .filter(col("split_count") > 1)
        .count()

      println(
        s"Connected components crossing splits: $componentOverlap"
      )

      require(
        componentOverlap == 0L,
        "Connected component leakage detected"
      )
      // Investigate potentially related flows
      // based on the original identifier and timestamp.

      val relatedFlows = preview
        .filter(
          col("flow_id").isNotNull &&
            col("timestamp_raw").isNotNull &&
            length(trim(col("flow_id"))) > 0 &&
            length(trim(col("timestamp_raw"))) > 0
        )
        .groupBy(
          "flow_id",
          "timestamp_raw"
        )
        .agg(

          countDistinct("split")
            .as("split_count"),

          count(lit(1))
            .as("records")
        )
        .filter(
          col("split_count") > 1
        )

      val relatedSummary = relatedFlows.agg(

        count(lit(1))
          .as("crossing_related_groups"),

        coalesce(
          sum("records"),
          lit(0L)
        ).as("affected_records")
      )

      println(
        "========== RELATED FLOW AUDIT =========="
      )

      relatedSummary.show(false)

      val relatedOverlap = relatedSummary
        .first()
        .getAs[Long]("crossing_related_groups")

      require(
        relatedOverlap == 0L,
        "Related flow leakage detected"
      )

      println(
        "RELATED FLOW LEAKAGE AUDIT: SUCCESS"
      )

      // Detailed class distribution

      val classDistribution = preview
        .groupBy("split", "label")
        .count()
        .orderBy(
          "split",
          "label"
        )
      println(
        "========== LARGEST COMPONENTS BY RECORDS =========="
      )

      val componentStatistics = preview
        .groupBy(
          "component_id",
          "split"
        )
        .agg(

          count(lit(1))
            .as("total_records"),

          sum(
            when(
              col("binary_label") === 0.0,
              1L
            ).otherwise(0L)
          ).as("benign_records"),

          sum(
            when(
              col("binary_label") === 1.0,
              1L
            ).otherwise(0L)
          ).as("attack_records")
        )

      componentStatistics
        .orderBy(desc("total_records"))
        .select(
          "split",
          "total_records",
          "benign_records",
          "attack_records"
        )
        .show(10, false)

      println(
        "========== MULTICLASS DISTRIBUTION =========="
      )

      classDistribution.show(45, false)

      val reports = Seq(
        "graphx_split_preview" -> summary,
        "graphx_related_flow_audit" -> relatedSummary,
        "graphx_split_class_distribution" -> classDistribution
      )

      reports.foreach { case (name, report) =>

        report.coalesce(1)
          .write
          .mode("overwrite")
          .option("header", "true")
          .csv(s"results/quality/$name")
      }

      preview.unpersist()

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("DATASET SPLIT PREVIEW COMPLETED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

    } finally {

      spark.stop()

    }
  }
}