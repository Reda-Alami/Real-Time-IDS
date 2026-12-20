package ids.data

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

object DataCleaner {

  val NullableFeatures: Set[String] = Set(
    "flow_bytes_per_second",
    "flow_packets_per_second"
  )

  private val metadataColumns = Set(
    "flow_id",
    "source_ip",
    "destination_ip",
    "timestamp_raw",
    "source_file",
    "label"
  )

  val KnownAttackLabels: Seq[String] = Seq(
    "DDOS",
    "PORTSCAN",
    "BOT",
    "INFILTRATION",
    "FTP-PATATOR",
    "SSH-PATATOR",
    "DOS HULK",
    "DOS GOLDENEYE",
    "DOS SLOWLORIS",
    "DOS SLOWHTTPTEST",
    "HEARTBLEED",
    "WEB ATTACK - BRUTE FORCE",
    "WEB ATTACK - XSS",
    "WEB ATTACK - SQL INJECTION"
  )

  private def normalizeLabel(
                              input: Column
                            ): Column = {

    val normalized = upper(trim(input))

    regexp_replace(
      normalized,
      "^WEB ATTACK[^A-Z0-9]+",
      "WEB ATTACK - "
    )
  }

  private def normalizeNumeric(
                                name: String
                              ): Column = {

    val numericValue =
      expr(s"try_cast(trim(`$name`) as double)")

    when(
      numericValue.isNull ||
        isnan(numericValue) ||
        numericValue === lit(Double.PositiveInfinity) ||
        numericValue === lit(Double.NegativeInfinity),

      lit(null).cast("double")

    ).otherwise(numericValue)
  }

  def prepare(df: DataFrame): DataFrame = {

    require(
      df.columns.length == 85,
      "Unexpected input schema"
    )

    val numericColumns = df.columns
      .filterNot(metadataColumns.contains)

    require(
      numericColumns.length == 79,
      "Expected 79 numerical candidates"
    )

    // Normalize attack labels

    val normalizedLabels = df.withColumn(
      "label",
      normalizeLabel(col("label"))
    )

    // Convert all numerical candidates

    val convertedColumns =
      normalizedLabels.columns.map { name =>

        if (numericColumns.contains(name)) {

          normalizeNumeric(name).as(name)

        } else {

          col(name)

        }
      }

    val typed = normalizedLabels
      .select(convertedColumns: _*)

    // Required numerical columns
    // Two throughput features remain nullable.

    val requiredNumericColumns =
      numericColumns.filterNot(
        NullableFeatures.contains
      )

    val invalidNumericCondition =
      requiredNumericColumns
        .map(name => col(name).isNull)
        .reduce(_ || _)

    // Assign cleaning status

    val audited = typed.withColumn(
      "cleaning_status",

      when(
        col("label").isNull ||
          length(col("label")) === 0,

        lit("UNLABELLED")

      ).when(

        not(
          col("label") === "BENIGN" ||
            col("label").isin(KnownAttackLabels: _*)
        ),

        lit("UNKNOWN_LABEL")

      ).when(

        invalidNumericCondition,

        lit("INVALID_NUMERIC")

      ).otherwise(

        lit("VALID")

      )
    )

    // Create binary classification target

    audited.withColumn(
      "binary_label",

      when(
        col("cleaning_status") =!= "VALID",
        lit(null).cast("double")

      ).when(
        col("label") === "BENIGN",
        lit(0.0)

      ).otherwise(
        lit(1.0)
      )
    )
  }

  def validRecords(
                    prepared: DataFrame
                  ): DataFrame = {

    prepared
      .filter(col("cleaning_status") === "VALID")
      .drop("cleaning_status")
  }

  def rejectedRecords(
                       prepared: DataFrame
                     ): DataFrame = {

    prepared.filter(
      col("cleaning_status") =!= "VALID"
    )
  }

  def clean(df: DataFrame): DataFrame = {

    validRecords(prepare(df))

  }
}