package ids.monitoring

import com.fasterxml.jackson.databind.ObjectMapper

import java.nio.file.{
  Files,
  Path,
  StandardCopyOption
}

object DashboardMetricsExporter {

  private val mapper = new ObjectMapper()

  // ====================================
  // LATENCY PERCENTILES
  // ====================================

  case class LatencyPercentiles(
                                 p50: Long,
                                 p95: Long,
                                 p99: Long
                               ) {

    require(
      p50 >= 0L &&
        p50 <= p95 &&
        p95 <= p99,
      "Invalid latency percentiles"
    )
  }

  // ====================================
  // DASHBOARD JSON EXPORT
  // ====================================

  def write(
             runDirectory: Path,
             metrics: MicroBatchMetrics,
             triggerSeconds: Int,
             latency: Option[LatencyPercentiles] = None,
             backlog: Option[Long] = None,
             latencySampleCount: Option[Long] = None
           ): Path = {

    require(
      metrics.queryName == "ids_predictions",
      "Expected prediction query metrics"
    )

    require(
      metrics.inputRows > 0,
      "Expected a non-empty micro-batch"
    )

    require(
      triggerSeconds > 0,
      "Trigger interval must be positive"
    )

    require(
      backlog.forall(_ >= 0L),
      "Backlog must be non-negative"
    )

    val directory =
      runDirectory.toAbsolutePath.normalize()

    val runId =
      directory.getFileName.toString

    require(
      runId.matches("[a-zA-Z0-9_-]+"),
      "Invalid dashboard run identifier"
    )

    Files.createDirectories(directory)

    val json = mapper.createObjectNode()

    // ====================================
    // IDENTIFICATION
    // ====================================

    json.put("schema_version", 1)

    json.put("run_id", runId)

    json.put("query_name", metrics.queryName)

    json.put("query_id", metrics.queryId)

    json.put("spark_run_id", metrics.runId)

    json.put("batch_id", metrics.batchId)

    json.put("timestamp_utc", metrics.timestamp)

    json.put("trigger_s", triggerSeconds)

    // ====================================
    // STREAMING PERFORMANCE
    // ====================================

    json.put("input_rows", metrics.inputRows)

    if (
      java.lang.Double.isFinite(
        metrics.inputRowsPerSecond
      ) && metrics.inputRowsPerSecond >= 0.0
    ) {

      json.put(
        "input_rows_per_s",
        metrics.inputRowsPerSecond
      )
    }

    if (
      java.lang.Double.isFinite(
        metrics.processedRowsPerSecond
      ) && metrics.processedRowsPerSecond >= 0.0
    ) {

      json.put(
        "processed_rows_per_s",
        metrics.processedRowsPerSecond
      )
    }

    if (metrics.batchDurationMs >= 0L) {

      json.put(
        "batch_duration_ms",
        metrics.batchDurationMs
      )
    }

    // ====================================
    // OPTIONAL LATENCY METRICS
    // ====================================

    latency.foreach { values =>

      json.put("p50_ms", values.p50)

      json.put("p95_ms", values.p95)

      json.put("p99_ms", values.p99)
    }

    // ====================================
    // OPTIONAL KAFKA BACKLOG
    // ====================================

    backlog.foreach { value =>

      json.put("backlog", value)
    }
    latencySampleCount.foreach { count =>

      require(count > 0L && latency.nonEmpty)

      json.put("latency_sample_count", count)

      json.put(
        "latency_scope",
        "cumulative_mirrored_predictions"
      )
    }
    // ====================================
    // ATOMIC FILE PUBLICATION
    // ====================================

    val output =
      directory.resolve("metrics.json")

    val temporary =
      Files.createTempFile(
        directory,
        "metrics-",
        ".tmp"
      )

    try {

      mapper
        .writerWithDefaultPrettyPrinter()
        .writeValue(
          temporary.toFile,
          json
        )

      Files.move(
        temporary,
        output,
        StandardCopyOption.ATOMIC_MOVE,
        StandardCopyOption.REPLACE_EXISTING
      )

      output

    } finally {

      Files.deleteIfExists(temporary)
    }
  }
}