package ids.monitoring

import com.fasterxml.jackson.databind.ObjectMapper

import java.nio.file.{Files, Path}

import scala.collection.JavaConverters._
import scala.collection.mutable

class DashboardLatencyReader(
                              runDirectory: Path
                            ) {

  import DashboardMetricsExporter.LatencyPercentiles

  private val mapper = new ObjectMapper()

  private val processedFiles =
    mutable.HashSet.empty[String]

  private val histogram =
    mutable.HashMap.empty[Long, Long]

  private var samples = 0L

  private var cached:
    Option[LatencyPercentiles] = None

  def sampleCount: Long = synchronized {
    samples
  }

  def refresh(): Option[LatencyPercentiles] =
    synchronized {

      if (!Files.isDirectory(runDirectory)) {
        return None
      }

      val directory = Files.list(runDirectory)

      val files = try {

        directory.iterator().asScala

          .filter { path =>

            Files.isRegularFile(path) &&
              path.getFileName.toString.matches(
                "predictions-[0-9]+\\.jsonl"
              )
          }

          .toVector

      } finally {
        directory.close()
      }

      var changed = false

      files.foreach { file =>

        val name = file.getFileName.toString

        if (!processedFiles.contains(name)) {

          val localHistogram =
            mutable.HashMap.empty[Long, Long]

          val lines = Files.lines(file)

          try {

            lines.iterator().asScala

              .filter(_.trim.nonEmpty)

              .foreach { line =>

                val json = mapper.readTree(line)

                val latency = json.get("latency_ms")

                if (
                  latency != null &&
                    latency.isIntegralNumber &&
                    latency.canConvertToLong &&
                    latency.asLong() >= 0L
                ) {

                  val value = latency.asLong()

                  localHistogram.update(
                    value,
                    localHistogram.getOrElse(
                      value, 0L
                    ) + 1L
                  )
                }
              }

          } finally {
            lines.close()
          }

          localHistogram.foreach {

            case (latency, count) =>

              histogram.update(
                latency,
                histogram.getOrElse(
                  latency, 0L
                ) + count
              )

              samples += count

              changed = true
          }

          processedFiles += name
        }
      }

      if (changed && samples > 0L) {

        val sorted =
          histogram.toVector.sortBy(_._1)

        def percentile(q: Double): Long = {

          val rank =
            math.ceil(samples.toDouble * q).toLong

          var cumulative = 0L

          sorted.find {

            case (_, count) =>

              cumulative += count

              cumulative >= rank

          }.get._1
        }

        cached = Some(

          LatencyPercentiles(

            p50 = percentile(0.50),

            p95 = percentile(0.95),

            p99 = percentile(0.99)
          )
        )
      }

      cached
    }
}