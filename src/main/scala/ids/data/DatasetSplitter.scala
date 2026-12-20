package ids.data

import ids.common.FeatureSchema

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

object DatasetSplitter {

  val Seed: Long = 42L

  val TrainPath = "data/processed/train"

  val ValidationPath = "data/processed/validation"

  val TestPath = "data/processed/test"

  def validateFeatures(df: DataFrame): Unit = {

    val detected = DuplicateAudit
      .baselineFeatures(df)
      .toSet

    val expected = FeatureSchema
      .BASELINE_FEATURES
      .toSet

    require(
      detected == expected,
      "Feature schema and dataset mismatch"
    )
  }

  def withContentId(df: DataFrame): DataFrame = {

    val contentColumns = df.columns
      .filterNot(_ == "source_file")
      .sorted
      .toSeq

    df.withColumn(
      "content_id",
      DuplicateAudit.fingerprint(
        df,
        contentColumns
      )
    )
  }

  def splitExpression(groupId: Column): Column = {

    val bucket = pmod(
      xxhash64(groupId, lit(Seed)),
      lit(10000L)
    )

    when(
      bucket < 7000L,
      lit("train")
    ).when(
      bucket < 8500L,
      lit("validation")
    ).otherwise(
      lit("test")
    )
  }

  def assignSplit(df: DataFrame): DataFrame = {

    df.withColumn(
      "split",
      splitExpression(
        col("feature_group_id")
      )
    )
  }

  def preview(df: DataFrame): DataFrame = {

    validateFeatures(df)

    val identified = DuplicateAudit
      .withFeatureGroup(
        withContentId(df)
      )

    val keys = identified.select(
      "content_id",
      "feature_group_id",
      "flow_id",
      "timestamp_raw",
      "label",
      "binary_label"
    )

    // Remove exact content duplicates from the preview.

    val unique = keys.dropDuplicates(
      "content_id"
    )

    assignSplit(unique)
  }
}