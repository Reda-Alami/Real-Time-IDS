package ids.monitoring

import com.fasterxml.jackson.databind.ObjectMapper

import java.nio.file.Files

object DashboardMetricsExporterTest {

  def main(args: Array[String]): Unit = {

    println("====================================")
    println("IDS - DASHBOARD METRICS EXPORTER TEST")
    println("====================================")

    val mapper = new ObjectMapper()

    val parent =
      Files.createTempDirectory("ids-dashboard-")

    val directory =
      parent.resolve("dashboard-test")

    try {

      // Synthetic test measurements

      val metrics = MicroBatchMetrics(

        queryName = "ids_predictions",

        queryId = "query-test-001",

        runId = "spark-run-test",

        batchId = 2L,

        timestamp = "2026-12-25T12:30:00Z",

        inputRows = 50L,

        inputRowsPerSecond = 10.0,

        processedRowsPerSecond = 16.0,

        batchDurationMs = 3100L,

        progressJson = "{}"
      )

      val latency =
        DashboardMetricsExporter.LatencyPercentiles(
          p50 = 920L,
          p95 = 1600L,
          p99 = 2200L
        )

      val output =
        DashboardMetricsExporter.write(

          runDirectory = directory,

          metrics = metrics,

          triggerSeconds = 5,

          latency = Some(latency),

          backlog = Some(0L)
        )

      require(Files.exists(output))

      val json =
        mapper.readTree(output.toFile)

      println("========== EXPORTED JSON ==========")

      println(
        mapper
          .writerWithDefaultPrettyPrinter()
          .writeValueAsString(json)
      )

      // ====================================
      // CONTRACT VERIFICATION
      // ====================================

      require(
        json.get("schema_version").asInt() == 1
      )

      require(
        json.get("run_id").asText() ==
          "dashboard-test"
      )

      require(
        json.get("spark_run_id").asText() ==
          "spark-run-test"
      )

      require(
        json.get("batch_id").asLong() == 2L
      )

      println("Dashboard contract: SUCCESS")

      // ====================================
      // PERFORMANCE VERIFICATION
      // ====================================

      require(
        json.get("input_rows").asLong() == 50L
      )

      require(
        json.get("input_rows_per_s")
          .asDouble() == 10.0
      )

      require(
        json.get("processed_rows_per_s")
          .asDouble() == 16.0
      )

      require(
        json.get("batch_duration_ms")
          .asLong() == 3100L
      )

      println("Throughput verification: SUCCESS")

      // ====================================
      // LATENCY VERIFICATION
      // ====================================

      require(
        json.get("p50_ms").asLong() == 920L
      )

      require(
        json.get("p95_ms").asLong() == 1600L
      )

      require(
        json.get("p99_ms").asLong() == 2200L
      )

      println("Latency verification: SUCCESS")

      require(
        json.get("backlog").asLong() == 0L
      )

      println("Backlog verification: SUCCESS")

      // ====================================
      // UPDATE WITHOUT OPTIONAL METRICS
      // ====================================

      DashboardMetricsExporter.write(

        runDirectory = directory,

        metrics = metrics.copy(batchId = 3L),

        triggerSeconds = 5
      )

      val updated =
        mapper.readTree(output.toFile)

      require(
        updated.get("batch_id").asLong() == 3L
      )

      require(!updated.has("p50_ms"))
      require(!updated.has("p95_ms"))
      require(!updated.has("p99_ms"))
      require(!updated.has("backlog"))

      println("Optional metrics verification: SUCCESS")

      println("Atomic replacement: SUCCESS")

      val files = Files.list(directory)

      try {

        require(files.count() == 1L)

      } finally {

        files.close()
      }

      println("Temporary file cleanup: SUCCESS")

      println("====================================")
      println("ALL DASHBOARD METRICS EXPORTER TESTS PASSED")
      println("====================================")

    } finally {

      Files.deleteIfExists(
        directory.resolve("metrics.json")
      )

      Files.deleteIfExists(directory)

      Files.deleteIfExists(parent)
    }
  }
}