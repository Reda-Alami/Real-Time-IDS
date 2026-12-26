package ids.monitoring

import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.streaming.StreamingQueryListener._

import scala.collection.mutable.ArrayBuffer

case class MicroBatchMetrics(
                              queryName: String,
                              queryId: String,
                              runId: String,
                              batchId: Long,
                              timestamp: String,
                              inputRows: Long,
                              inputRowsPerSecond: Double,
                              processedRowsPerSecond: Double,
                              batchDurationMs: Long,
                              progressJson: String
                            )

class StreamingMetrics(
                        onBatch: MicroBatchMetrics => Unit =
                        (_: MicroBatchMetrics) => (),
                        retainHistory: Boolean = true
                      ) extends StreamingQueryListener {

  private val batches =
    ArrayBuffer.empty[MicroBatchMetrics]

  override def onQueryStarted(
                               event: QueryStartedEvent
                             ): Unit = {

    println(s"[METRICS] Query started: ${event.name}")
  }

  override def onQueryProgress(
                                event: QueryProgressEvent
                              ): Unit = {

    val progress = event.progress

    val duration = Option(
      progress.durationMs.get("triggerExecution")
    ).map(_.longValue()).getOrElse(-1L)

    val metrics = MicroBatchMetrics(
      queryName = progress.name,
      queryId = progress.id.toString,
      runId = progress.runId.toString,
      batchId = progress.batchId,
      timestamp = progress.timestamp,
      inputRows = progress.numInputRows,
      inputRowsPerSecond = progress.inputRowsPerSecond,
      processedRowsPerSecond = progress.processedRowsPerSecond,
      batchDurationMs = duration,
      progressJson = progress.json
    )

    if (retainHistory) {

      batches.synchronized {

        batches += metrics
      }
    }

    onBatch(metrics)
  }

  override def onQueryIdle(
                            event: QueryIdleEvent
                          ): Unit = ()

  override def onQueryTerminated(
                                  event: QueryTerminatedEvent
                                ): Unit = {

    println(s"[METRICS] Query terminated: ${event.id}")
  }

  def snapshot(): Vector[MicroBatchMetrics] = {

    batches.synchronized {
      batches.toVector
    }
  }

  def clear(): Unit = {

    batches.synchronized {
      batches.clear()
    }
  }
}