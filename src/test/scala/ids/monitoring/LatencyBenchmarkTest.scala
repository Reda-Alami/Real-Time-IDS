package ids.monitoring

import ids.config.ProjectConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object LatencyBenchmarkTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Latency Benchmark Test")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println("====================================")
      println("IDS - LATENCY BENCHMARK TEST")
      println("====================================")

      // 1. Generate 100 valid latencies: 1 to 100 ms

      val valid = spark.range(1, 101)
        .select(col("id").as("latency_ms"))

      // 2. Generate invalid latencies

      val invalid = spark.range(1)
        .selectExpr(
          "CAST(NULL AS BIGINT) AS latency_ms"
        )
        .unionByName(
          spark.range(1)
            .selectExpr(
              "CAST(-1 AS BIGINT) AS latency_ms"
            )
        )

      val predictions = valid.unionByName(invalid)

      // 3. Calculate latency metrics

      val summary = LatencyBenchmark
        .summarize(predictions)

      summary.show(false)

      val result = summary.first()

      // 4. Verify record counts

      require(
        result.getAs[Long]("total_records") == 102L
      )

      require(
        result.getAs[Long]("valid_latencies") == 100L
      )

      require(
        result.getAs[Long]("invalid_latencies") == 2L
      )

      println("Record counts verification: SUCCESS")

      // 5. Verify basic statistics

      require(
        result.getAs[Long]("min_latency_ms") == 1L
      )

      require(
        result.getAs[Long]("max_latency_ms") == 100L
      )

      require(
        math.abs(
          result.getAs[Double]("avg_latency_ms") - 50.5
        ) < 0.000001
      )

      println("Latency statistics verification: SUCCESS")

      // 6. Verify approximate percentiles

      val p50 = result.getAs[Long]("p50_latency_ms")
      val p95 = result.getAs[Long]("p95_latency_ms")
      val p99 = result.getAs[Long]("p99_latency_ms")

      require(math.abs(p50 - 50L) <= 1L)
      require(math.abs(p95 - 95L) <= 1L)
      require(math.abs(p99 - 99L) <= 1L)

      require(p50 <= p95 && p95 <= p99)

      println("Percentile verification: SUCCESS")

      // 7. Verify zero latency

      val zero = spark.range(1)
        .selectExpr("CAST(0 AS BIGINT) AS latency_ms")

      val zeroResult = LatencyBenchmark
        .summarize(zero)
        .first()

      require(
        zeroResult.getAs[Long]("valid_latencies") == 1L
      )

      require(
        zeroResult.getAs[Double]("avg_latency_ms") == 0.0
      )

      println("Zero latency verification: SUCCESS")

      // 8. Verify invalid-only dataset

      val invalidResult = LatencyBenchmark
        .summarize(invalid)
        .first()

      require(
        invalidResult.getAs[Long]("valid_latencies") == 0L
      )

      require(
        invalidResult.isNullAt(
          invalidResult.fieldIndex("avg_latency_ms")
        )
      )

      println("Invalid-only dataset verification: SUCCESS")

      // 9. Verify empty dataset

      val emptyResult = LatencyBenchmark
        .summarize(valid.limit(0))
        .first()

      require(
        emptyResult.getAs[Long]("total_records") == 0L
      )

      require(
        emptyResult.isNullAt(
          emptyResult.fieldIndex("avg_latency_ms")
        )
      )

      println("Empty dataset verification: SUCCESS")

      println("====================================")
      println("ALL LATENCY BENCHMARK TESTS PASSED")
      println("====================================")

    } finally {

      spark.stop()

    }
  }
}