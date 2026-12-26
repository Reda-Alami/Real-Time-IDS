package ids.data

import java.nio.file.{Files, Paths}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object DatasetSplitExport {

  val StagingPath =
    "data/processed/split_staging.parquet"

  private val expectedCounts = Map(
    "train" -> 2042185L,
    "validation" -> 393150L,
    "test" -> 395205L
  )

  private val expectedAttacks = Map(
    "train" -> 398304L,
    "validation" -> 77839L,
    "test" -> 81502L
  )

  private val outputPaths = Map(
    "train" -> DatasetSplitter.TrainPath,
    "validation" -> DatasetSplitter.ValidationPath,
    "test" -> DatasetSplitter.TestPath
  )

  // ==========================================
  // PREPARE COMPLETE DATASET
  // ==========================================

  def prepareDataset(df: DataFrame): DataFrame = {

    DatasetSplitter.validateFeatures(df)

    val identified = DuplicateAudit
      .withFeatureGroup(
        DatasetSplitter.withContentId(df)
      )

    // Keep one deterministic representative
    // for each exact content identifier.

    val duplicateWindow = Window
      .partitionBy("content_id")
      .orderBy(
        col("source_file").asc_nulls_last
      )

    val unique = identified
      .withColumn(
        "_row_number",
        row_number().over(duplicateWindow)
      )
      .filter(col("_row_number") === 1)
      .drop("_row_number")

    val grouped =
      DatasetSplitter.withComponents(unique)

    DatasetSplitter.assignSplit(grouped)
  }

  // ==========================================
  // VALIDATE EXPORTED DATA
  // ==========================================

  def validate(saved: DataFrame): Unit = {

    val summary = saved
      .groupBy("split")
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
        ).as("attack_records"),

        countDistinct("label")
          .as("known_classes")
      )

    println("========== EXPORTED SPLIT DISTRIBUTION ==========")

    summary.show(false)

    val rows = summary.collect()

    require(
      rows.length == 3,
      "Expected three exported partitions"
    )

    rows.foreach { row =>

      val split = row.getAs[String]("split")

      val total = row.getAs[Long](
        "total_records"
      )

      val benign = row.getAs[Long](
        "benign_records"
      )

      val attack = row.getAs[Long](
        "attack_records"
      )

      require(
        expectedCounts(split) == total,
        s"Record count mismatch: $split"
      )

      require(
        expectedAttacks(split) == attack,
        s"Attack count mismatch: $split"
      )

      require(
        benign + attack == total,
        s"Invalid binary labels: $split"
      )
    }

    // Check exact content uniqueness.

    val duplicateCount = saved
      .groupBy("content_id")
      .count()
      .filter(col("count") > 1)
      .count()

    println(
      s"Remaining exact duplicate groups: $duplicateCount"
    )

    require(
      duplicateCount == 0L,
      "Exact duplicates remain in exported dataset"
    )

    // Check feature and component overlap.

    Seq(
      "feature_group_id",
      "component_id"
    ).foreach { name =>

      val overlap = saved
        .groupBy(name)
        .agg(
          countDistinct("split")
            .as("split_count")
        )
        .filter(col("split_count") > 1)
        .count()

      println(s"$name crossing splits: $overlap")

      require(
        overlap == 0L,
        s"Leakage detected: $name"
      )
    }

    // Check potentially related network flows.

    val relatedOverlap = saved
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
          .as("split_count")
      )
      .filter(col("split_count") > 1)
      .count()

    println(
      s"Related flow groups crossing splits: $relatedOverlap"
    )

    require(
      relatedOverlap == 0L,
      "Related flow leakage detected"
    )

    summary.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("results/quality/final_split_distribution")

    println("Split verification: SUCCESS")
  }

  // ==========================================
  // MAIN EXPORT
  // ==========================================

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Final Dataset Export")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "128")
      .config("spark.sql.codegen.wholeStage", "false")
      .config("spark.sql.autoBroadcastJoinThreshold", "-1")
      .config(
        "spark.sql.adaptive.autoBroadcastJoinThreshold",
        "-1"
      )
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val start = System.nanoTime()

    try {

      println("====================================")
      println("IDS - FINAL DATASET EXPORT")
      println("====================================")

      val staging = Paths.get(StagingPath)
        .toAbsolutePath

      Files.createDirectories(staging.getParent)

      outputPaths.values.foreach { path =>

        require(
          !Files.exists(Paths.get(path)),
          s"Output already exists: $path"
        )
      }

      require(
        !Files.exists(staging),
        "Staging output already exists"
      )

      val raw = spark.read.parquet(
        CleanedDatasetExport.OutputPath
      )

      val prepared = prepareDataset(raw)

      println("========== WRITING PARTITIONS ==========")

      prepared
        .coalesce(32)
        .write
        .mode("errorifexists")
        .option("compression", "snappy")
        .partitionBy("split")
        .parquet(staging.toUri.toString)

      println("Staging export: SUCCESS")

      // Verify actual saved data before publishing.

      val saved = spark.read.parquet(
        staging.toUri.toString
      )

      validate(saved)

      // Publish the verified partition directories.

      outputPaths.foreach { case (split, path) =>

        val source = staging.resolve(
          s"split=$split"
        )

        val destination = Paths.get(path)
          .toAbsolutePath

        require(
          Files.isDirectory(source),
          s"Missing staging partition: $split"
        )

        Files.move(
          source,
          destination
        )

        println(
          s"Partition published: $destination"
        )
      }

      val elapsed =
        (System.nanoTime() - start) / 1e9

      println("====================================")
      println("ALL FINAL PARTITIONS EXPORTED")
      println(f"Execution time: $elapsed%.2f seconds")
      println("====================================")

    } finally {

      spark.stop()

    }
  }
}