package ids.data

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DoubleType

object DataQuality {

  private val networkColumns = Set(
    "source_port",
    "destination_port",
    "protocol"
  )

  case class ColumnQuality(
                            feature: String,
                            role: String,
                            total_records: Long,
                            missing_count: Long,
                            nan_count: Long,
                            infinite_count: Long,
                            finite_count: Long,
                            min_value: Option[Double],
                            max_value: Option[Double],
                            is_constant: Boolean
                          )

  def analyze(df: DataFrame): DataFrame = {

    val spark = df.sparkSession

    import spark.implicits._

    val numericColumns = df.schema.fields
      .filter(field =>
        field.dataType == DoubleType &&
          field.name != "binary_label"
      )
      .map(_.name)

    require(
      numericColumns.length == 79,
      "Expected 79 numerical candidates"
    )

    val totalRecords = df.count()

    println("====================================")
    println("CICIDS2017 - NUMERICAL DATA QUALITY")
    println("====================================")

    println(s"Total records: $totalRecords")
    println(s"Numerical columns: ${numericColumns.length}")

    val statistics = numericColumns
      .grouped(12)
      .flatMap { batch =>

        println(
          s"Analyzing ${batch.length} numerical columns..."
        )

        val expressions = batch.flatMap { name =>

          val c = col(name)

          val infinite =
            c === lit(Double.PositiveInfinity) ||
              c === lit(Double.NegativeInfinity)

          val finite =
            c.isNotNull &&
              !isnan(c) &&
              !infinite

          Seq(

            sum(
              when(c.isNull, 1L)
                .otherwise(0L)
            ).as(s"${name}_missing"),

            sum(
              when(isnan(c), 1L)
                .otherwise(0L)
            ).as(s"${name}_nan"),

            sum(
              when(infinite, 1L)
                .otherwise(0L)
            ).as(s"${name}_infinite"),

            sum(
              when(finite, 1L)
                .otherwise(0L)
            ).as(s"${name}_finite"),

            min(
              when(finite, c)
            ).as(s"${name}_min"),

            max(
              when(finite, c)
            ).as(s"${name}_max")
          )
        }

        val row = df.agg(
          expressions.head,
          expressions.tail: _*
        ).first()

        batch.map { name =>

          val missing = row.getAs[Long](
            s"${name}_missing"
          )

          val nan = row.getAs[Long](
            s"${name}_nan"
          )

          val infinite = row.getAs[Long](
            s"${name}_infinite"
          )

          val finite = row.getAs[Long](
            s"${name}_finite"
          )

          val minValue = Option(
            row.getAs[java.lang.Double](
              s"${name}_min"
            )
          ).map(_.doubleValue())

          val maxValue = Option(
            row.getAs[java.lang.Double](
              s"${name}_max"
            )
          ).map(_.doubleValue())

          val constant =
            finite > 0 &&
              minValue == maxValue

          val role =
            if (networkColumns.contains(name))
              "NETWORK_METADATA"
            else
              "ML_FEATURE"

          ColumnQuality(
            feature = name,
            role = role,
            total_records = totalRecords,
            missing_count = missing,
            nan_count = nan,
            infinite_count = infinite,
            finite_count = finite,
            min_value = minValue,
            max_value = maxValue,
            is_constant = constant
          )
        }
      }
      .toSeq

    statistics.toDF()
      .orderBy("feature")
  }

  def validate(quality: DataFrame): Unit = {

    val columnsWithMissing = quality
      .filter(col("missing_count") > 0)
      .select("feature")
      .collect()
      .map(_.getString(0))
      .toSet

    val expectedNullable = Set(
      "flow_bytes_per_second",
      "flow_packets_per_second"
    )

    require(
      columnsWithMissing == expectedNullable,
      "Unexpected columns with missing values"
    )

    require(
      quality.filter(col("nan_count") > 0)
        .count() == 0,
      "NaN values detected"
    )

    require(
      quality.filter(col("infinite_count") > 0)
        .count() == 0,
      "Infinite values detected"
    )

    require(
      quality.filter(
        col("missing_count") +
          col("nan_count") +
          col("infinite_count") +
          col("finite_count") =!= col("total_records")
      ).count() == 0,
      "Inconsistent quality statistics"
    )

    require(
      quality.filter(
        col("role") === "ML_FEATURE"
      ).count() == 76,
      "Unexpected baseline feature count"
    )

    println("NUMERICAL DATA QUALITY: SUCCESS")
  }
}