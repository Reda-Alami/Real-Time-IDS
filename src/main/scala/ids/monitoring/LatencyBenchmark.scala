package ids.monitoring

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.LongType

object LatencyBenchmark {

  def summarize(predictions: DataFrame): DataFrame = {

    require(
      predictions.columns.contains("latency_ms"),
      "Missing latency_ms column"
    )

    require(
      predictions.schema("latency_ms").dataType == LongType,
      "latency_ms must be LongType"
    )

    require(
      !predictions.isStreaming,
      "Expected persisted batch predictions"
    )

    val prepared = predictions.withColumn(
      "valid_latency",
      when(
        col("latency_ms").isNotNull &&
          col("latency_ms") >= 0L,
        col("latency_ms")
      )
    )

    val summary = prepared.agg(

      count(lit(1))
        .as("total_records"),

      count(col("valid_latency"))
        .as("valid_latencies"),

      count(
        when(
          col("valid_latency").isNull,
          lit(1)
        )
      ).as("invalid_latencies"),

      min(col("valid_latency"))
        .as("min_latency_ms"),

      avg(col("valid_latency"))
        .as("avg_latency_ms"),

      max(col("valid_latency"))
        .as("max_latency_ms"),

      stddev_pop(col("valid_latency"))
        .as("stddev_latency_ms"),

      expr(
        "percentile_approx(valid_latency, " +
          "array(0.50, 0.95, 0.99), 10000)"
      ).as("percentiles")
    )

    summary
      .withColumn(
        "p50_latency_ms",
        col("percentiles").getItem(0)
      )
      .withColumn(
        "p95_latency_ms",
        col("percentiles").getItem(1)
      )
      .withColumn(
        "p99_latency_ms",
        col("percentiles").getItem(2)
      )
      .drop("percentiles")
  }

  def printSummary(predictions: DataFrame): Unit = {

    println("====================================")
    println("IDS - LATENCY BENCHMARK")
    println("====================================")

    summarize(predictions).show(false)
  }
}