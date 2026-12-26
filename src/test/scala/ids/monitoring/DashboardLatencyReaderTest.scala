package ids.monitoring

import java.nio.file.Files
import java.nio.charset.StandardCharsets

object DashboardLatencyReaderTest {

  def main(args: Array[String]): Unit = {

    println("====================================")
    println("IDS - DASHBOARD LATENCY READER TEST")
    println("====================================")

    val root =
      Files.createTempDirectory("ids-latency-reader")

    val firstFile =
      root.resolve("predictions-0.jsonl")

    val secondFile =
      root.resolve("predictions-1.jsonl")

    try {

      val reader =
        new DashboardLatencyReader(root)

      require(reader.refresh().isEmpty)

      require(reader.sampleCount == 0L)

      println("Empty directory verification: SUCCESS")

      // First 50 latency samples

      val firstRows = (1 to 50).map { value =>

        s"""{"latency_ms":$value}"""
      }

      Files.write(
        firstFile,
        firstRows.mkString("\n")
          .getBytes(StandardCharsets.UTF_8)
      )

      val first =
        reader.refresh().get

      require(reader.sampleCount == 50L)

      require(first.p50 == 25L)
      require(first.p95 == 48L)
      require(first.p99 == 50L)

      println("First batch verification: SUCCESS")

      // Refresh without new files

      require(reader.refresh().contains(first))

      require(reader.sampleCount == 50L)

      println("Duplicate file prevention: SUCCESS")

      // Additional 50 valid samples and invalid values

      val secondRows = (51 to 100).map { value =>

        s"""{"latency_ms":$value}"""
      } ++ Seq(

        """{"latency_ms":null}""",

        """{"latency_ms":-10}""",

        """{}"""
      )

      Files.write(
        secondFile,
        secondRows.mkString("\n")
          .getBytes(StandardCharsets.UTF_8)
      )

      val result =
        reader.refresh().get

      require(reader.sampleCount == 100L)

      println("Invalid latency exclusion: SUCCESS")

      require(result.p50 == 50L)

      require(result.p95 == 95L)

      require(result.p99 == 99L)

      println(s"Valid samples: ${reader.sampleCount}")

      println(s"P50: ${result.p50} ms")

      println(s"P95: ${result.p95} ms")

      println(s"P99: ${result.p99} ms")

      println("Cumulative percentile verification: SUCCESS")

      // Simulate reader restart

      val recovered =
        new DashboardLatencyReader(root)

      require(recovered.refresh().contains(result))

      require(recovered.sampleCount == 100L)

      println("Reader recovery verification: SUCCESS")

      println("====================================")
      println("ALL DASHBOARD LATENCY READER TESTS PASSED")
      println("====================================")

    } finally {

      Files.deleteIfExists(firstFile)

      Files.deleteIfExists(secondFile)

      Files.deleteIfExists(root)
    }
  }
}