package ids.monitoring

import ids.config.ProjectConfig

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

import java.nio.file.Files
import java.nio.charset.StandardCharsets

import scala.collection.JavaConverters._

object StreamingMetricsTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS - Streaming Metrics Test")
      .master(ProjectConfig.SPARK_MASTER)
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val metrics = new StreamingMetrics()

    val root = Files.createTempDirectory("ids-metrics-test")

    val inputPath = Files.createDirectories(
      root.resolve("input")
    )

    val outputPath = root.resolve("output")
    val checkpointPath = root.resolve("checkpoint")

    var query: Option[StreamingQuery] = None

    spark.streams.addListener(metrics)

    try {

      println("====================================")
      println("IDS - STREAMING METRICS TEST")
      println("====================================")

      // 1. Create five synthetic events in two files

      Files.write(
        inputPath.resolve("batch1.txt"),
        "event-001\nevent-002\nevent-003\n"
          .getBytes(StandardCharsets.UTF_8)
      )

      Files.write(
        inputPath.resolve("batch2.txt"),
        "event-004\nevent-005\n"
          .getBytes(StandardCharsets.UTF_8)
      )

      // 2. Configure streaming source

      val events = spark.readStream
        .format("text")
        .option("maxFilesPerTrigger", 1)
        .load(inputPath.toString)

      require(events.isStreaming)

      // 3. Start streaming query

      val runningQuery = events.writeStream
        .queryName("ids_metrics_test")
        .format("parquet")
        .outputMode("append")
        .option(
          "checkpointLocation",
          checkpointPath.toString
        )
        .trigger(Trigger.AvailableNow())
        .start(outputPath.toString)

      query = Some(runningQuery)

      require(
        runningQuery.awaitTermination(60000L),
        "Streaming query timed out"
      )

      // 4. Wait for asynchronous listener callbacks

      val deadline =
        System.nanoTime() + 15000000000L

      while (
        metrics.snapshot()
          .filter(_.runId == runningQuery.runId.toString)
          .map(_.inputRows).sum < 5L &&
          System.nanoTime() < deadline
      ) {
        Thread.sleep(100)
      }

      // 5. Collect metrics

      val batches = metrics.snapshot()
        .filter(_.runId == runningQuery.runId.toString)
        .filter(_.inputRows > 0)
        .sortBy(_.batchId)

      val totalInput = batches.map(_.inputRows).sum

      val totalOutput = spark.read
        .parquet(outputPath.toString)
        .count()

      println("========== MICRO-BATCH METRICS ==========")

      import spark.implicits._

      batches.toDF()
        .select(
          "queryName",
          "batchId",
          "inputRows",
          "inputRowsPerSecond",
          "processedRowsPerSecond",
          "batchDurationMs"
        )
        .show(false)

      // 6. Verify results

      require(batches.size == 2)

      require(totalInput == 5L)

      require(totalOutput == 5L)

      require(
        batches.map(_.batchId).distinct.size ==
          batches.size
      )

      require(
        batches.forall(
          _.queryId == runningQuery.id.toString
        )
      )

      require(
        batches.forall(_.batchDurationMs >= 0)
      )

      require(
        batches.forall(_.processedRowsPerSecond > 0)
      )

      require(
        batches.forall(_.progressJson.nonEmpty)
      )

      println(s"Micro-batches: ${batches.size}")
      println(s"Total input records: $totalInput")
      println(s"Total output records: $totalOutput")

      println("Batch count verification: SUCCESS")
      println("Record conservation: SUCCESS")
      println("Query traceability: SUCCESS")
      println("Throughput verification: SUCCESS")
      println("Batch duration verification: SUCCESS")
      println("Progress JSON verification: SUCCESS")

      println("====================================")
      println("ALL STREAMING METRICS TESTS PASSED")
      println("====================================")

    } finally {

      query.filter(_.isActive).foreach(_.stop())

      spark.streams.removeListener(metrics)

      spark.stop()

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