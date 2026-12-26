package ids.monitoring

import java.nio.file.Files
import java.nio.charset.StandardCharsets

import scala.collection.JavaConverters._

object BenchmarkProgressRecorderTest {

  def main(args: Array[String]): Unit = {

    println("====================================")
    println("IDS - BENCHMARK PROGRESS RECORDER TEST")
    println("====================================")

    val root =
      Files.createTempDirectory("ids-benchmark-test")

    try {

      val metrics = MicroBatchMetrics(

        queryName = "ids_predictions",

        queryId = "query-test",

        runId = "spark-run-01",

        batchId = 0L,

        timestamp = "2026-12-26T10:00:00Z",

        inputRows = 50L,

        inputRowsPerSecond = 10.0,

        processedRowsPerSecond = 12.0,

        batchDurationMs = 4000L,

        progressJson =
          """{"batchId":0,"numInputRows":50}"""
      )

      val first =
        BenchmarkProgressRecorder.record(
          root,
          metrics
        )

      require(Files.exists(first))

      val saved = new String(

        Files.readAllBytes(first),

        StandardCharsets.UTF_8
      )

      require(saved == metrics.progressJson)

      println("Raw progress preservation: SUCCESS")

      val second =
        BenchmarkProgressRecorder.record(

          root,

          metrics.copy(

            batchId = 1L,

            progressJson =
              """{"batchId":1,"numInputRows":50}"""
          )
        )

      require(Files.exists(second))

      require(first != second)

      println("Independent batch history: SUCCESS")

      val repeated =
        BenchmarkProgressRecorder.record(
          root,
          metrics
        )

      require(repeated == first)

      println("Duplicate file prevention: SUCCESS")

      val recovered =
        BenchmarkProgressRecorder.record(

          root,

          metrics.copy(runId = "spark-run-02")
        )

      require(recovered != first)

      println("Restart traceability: SUCCESS")

      val files =
        Files.list(root.resolve("raw_progress"))

      try {

        require(files.count() == 3L)

      } finally {

        files.close()
      }

      println("History file count: SUCCESS")

      println("====================================")
      println("ALL BENCHMARK PROGRESS RECORDER TESTS PASSED")
      println("====================================")

    } finally {

      val paths = Files.walk(root)

      try {

        paths.iterator().asScala
          .toVector
          .sortBy(_.getNameCount)
          .reverse
          .foreach(path => Files.deleteIfExists(path))

      } finally {

        paths.close()
      }
    }
  }
}