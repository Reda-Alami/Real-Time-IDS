package ids.monitoring

import java.nio.charset.StandardCharsets

import java.nio.file.{
  Files,
  Path,
  StandardCopyOption
}

object BenchmarkProgressRecorder {

  def record(
              runDirectory: Path,
              metrics: MicroBatchMetrics
            ): Path = {

    require(
      metrics.queryName == "ids_predictions"
    )

    require(metrics.inputRows > 0L)

    require(metrics.batchId >= 0L)

    require(
      metrics.runId.matches("[a-zA-Z0-9_-]+")
    )

    require(metrics.progressJson.trim.nonEmpty)

    val directory = Files.createDirectories(

      runDirectory.resolve("raw_progress")
    )

    val fileName =
      s"${metrics.runId}-${metrics.batchId}.json"

    val output = directory.resolve(fileName)

    val temporary = Files.createTempFile(

      directory,

      "progress-",

      ".tmp"
    )

    try {

      Files.write(

        temporary,

        metrics.progressJson.getBytes(
          StandardCharsets.UTF_8
        )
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