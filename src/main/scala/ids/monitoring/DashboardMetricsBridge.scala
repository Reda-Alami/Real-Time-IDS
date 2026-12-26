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

    require(triggerSeconds > 0)

    val latencyReader =
      new DashboardLatencyReader(runDirectory)

    var latestPrediction:
      Option[MicroBatchMetrics] = None

    def publish(): Unit = {

      latestPrediction.foreach { metrics =>

        val latency = latencyReader.refresh()

        val backlog =
          KafkaBacklog.compute(metrics.progressJson)

        val output =
          DashboardMetricsExporter.write(

            runDirectory = runDirectory,

            metrics = metrics,

            triggerSeconds = triggerSeconds,

            latency = latency,

            backlog = backlog,

            latencySampleCount =
              latency.map(_ => latencyReader.sampleCount)
          )

        println(
          s"[DASHBOARD] Batch ${metrics.batchId}"
        )

        println(
          s"[DASHBOARD] Backlog: $backlog"
        )

        println(
          s"[DASHBOARD] Latency samples: " +
            latencyReader.sampleCount
        )

        println(
          s"[DASHBOARD] Metrics exported: $output"
        )
      }
    }

    val listener = new StreamingMetrics(

      onBatch = metrics => {

        try {

          if (
            metrics.queryName == "ids_predictions" &&
              metrics.inputRows > 0L
          ) {

            latestPrediction = Some(metrics)

            try {

              BenchmarkProgressRecorder.record(
                runDirectory = runDirectory,
                metrics = metrics
              )

            } catch {

              case NonFatal(error) =>

                System.err.println(
                  s"[BENCHMARK] Progress recording failed: " +
                    error.getMessage
                )
            }

            publish()

          } else if (
            metrics.queryName == "live_predictions" &&
              metrics.inputRows > 0L
          ) {

            publish()
          }

        } catch {

          case NonFatal(error) =>

            System.err.println(
              s"[DASHBOARD] Export failed: " +
                error.getMessage
            )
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