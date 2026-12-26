package ids.data

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DoubleType

object DuplicateAudit {

  private val networkColumns = Set(
    "source_port",
    "destination_port",
    "protocol"
  )

  case class DuplicateSummary(
                               audit_type: String,
                               total_records: Long,
                               distinct_groups: Long,
                               duplicate_groups: Long,
                               records_in_duplicate_groups: Long,
                               excess_records: Long,
                               binary_conflict_groups: Long,
                               records_in_conflict_groups: Long
                             )

  // Baseline numerical features

  def baselineFeatures(df: DataFrame): Seq[String] = {

    val features = df.schema.fields
      .filter(field =>
        field.dataType == DoubleType &&
          field.name != "binary_label" &&
          !networkColumns.contains(field.name)
      )
      .map(_.name)
      .sorted
      .toSeq

    require(
      features.length == 76,
      "Expected 76 baseline features"
    )

    features
  }

  // Deterministic hash preserving null positions

  def fingerprint(
                   df: DataFrame,
                   columns: Seq[String]
                 ): Column = {

    val fields = columns.map { name =>

      val c = col(name)

      if (
        df.schema(name).dataType == DoubleType
      ) {

        // Normalize negative zero and positive zero

        when(
          c === 0.0,
          lit(0.0)
        ).otherwise(c).as(name)

      } else {

        c.as(name)

      }
    }

    sha2(
      to_json(
        struct(fields: _*),
        Map("ignoreNullFields" -> "false")
      ),
      256
    )
  }

  // Feature group identifier reusable by DatasetSplitter

  def withFeatureGroup(
                        df: DataFrame
                      ): DataFrame = {

    df.withColumn(
      "feature_group_id",
      fingerprint(df, baselineFeatures(df))
    )
  }

  private def audit(
                     df: DataFrame,
                     columns: Seq[String],
                     auditType: String
                   ): DuplicateSummary = {

    println(s"Running audit: $auditType")

    val groups = df.select(

        fingerprint(df, columns)
          .as("group_id"),

        col("binary_label")

      ).groupBy("group_id")
      .agg(

        count(lit(1))
          .as("group_size"),

        min("binary_label")
          .as("min_label"),

        max("binary_label")
          .as("max_label")
      )

    val result = groups.agg(

      sum("group_size")
        .as("total_records"),

      count(lit(1))
        .as("distinct_groups"),

      sum(
        when(
          col("group_size") > 1,
          1L
        ).otherwise(0L)
      ).as("duplicate_groups"),

      sum(
        when(
          col("group_size") > 1,
          col("group_size")
        ).otherwise(0L)
      ).as("records_in_duplicate_groups"),

      sum(
        col("group_size") - 1L
      ).as("excess_records"),

      sum(
        when(
          col("min_label") =!= col("max_label"),
          1L
        ).otherwise(0L)
      ).as("binary_conflict_groups"),

      sum(
        when(
          col("min_label") =!= col("max_label"),
          col("group_size")
        ).otherwise(0L)
      ).as("records_in_conflict_groups")

    ).first()

    DuplicateSummary(
      audit_type = auditType,

      total_records =
        result.getAs[Long]("total_records"),

      distinct_groups =
        result.getAs[Long]("distinct_groups"),

      duplicate_groups =
        result.getAs[Long]("duplicate_groups"),

      records_in_duplicate_groups =
        result.getAs[Long](
          "records_in_duplicate_groups"
        ),

      excess_records =
        result.getAs[Long]("excess_records"),

      binary_conflict_groups =
        result.getAs[Long]("binary_conflict_groups"),

      records_in_conflict_groups =
        result.getAs[Long](
          "records_in_conflict_groups"
        )
    )
  }

  def analyze(df: DataFrame): DataFrame = {

    val spark = df.sparkSession

    import spark.implicits._

    println("====================================")
    println("CICIDS2017 - DUPLICATE AUDIT")
    println("====================================")

    // Ignore source_file to detect identical content
    // originating from different CSV files.

    val contentColumns = df.columns
      .filterNot(_ == "source_file")
      .sorted
      .toSeq

    val contentAudit = audit(
      df,
      contentColumns,
      "EXACT_CONTENT"
    )

    val featureAudit = audit(
      df,
      baselineFeatures(df),
      "BASELINE_FEATURES"
    )

    Seq(
      contentAudit,
      featureAudit
    ).toDF()
  }
}