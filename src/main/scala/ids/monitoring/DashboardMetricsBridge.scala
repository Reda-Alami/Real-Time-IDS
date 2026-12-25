package ids.monitoring

import org.apache.spark.sql.SparkSession

import java.nio.file.Path

import scala.util.control.NonFatal

object DashboardMetricsBridge {

  def attach(
              spark: SparkSession,
              runDirectory: Path,
              triggerSeconds: Int
            ): StreamingMetrics = {

    require(
      triggerSeconds > 0,
      "Invalid trigger interval"
    )

    val listener = new StreamingMetrics(

      onBatch = metrics => {

        if (
          metrics.queryName == "ids_predictions" &&
            metrics.inputRows > 0L
        ) {

          try {

            val output =
              DashboardMetricsExporter.write(

                runDirectory = runDirectory,

                metrics = metrics,

                triggerSeconds = triggerSeconds
              )

            println(
              s"[DASHBOARD] Batch ${metrics.batchId}"
            )

            println(
              s"[DASHBOARD] Metrics exported: $output"
            )

          } catch {

            case NonFatal(error) =>

              System.err.println(
                s"[DASHBOARD] Export failed: ${error.getMessage}"
              )
          }
        }
      },

      retainHistory = false
    )

    spark.streams.addListener(listener)

    println("====================================")
    println("IDS - DASHBOARD METRICS BRIDGE")
    println("====================================")

    println(s"Output directory: $runDirectory")

    println(s"Trigger: $triggerSeconds seconds")

    println("Dashboard metrics bridge: ACTIVE")

    listener
  }

  def detach(
              spark: SparkSession,
              listener: StreamingMetrics
            ): Unit = {

    spark.streams.removeListener(listener)

    println("Dashboard metrics bridge: STOPPED")
  }
}