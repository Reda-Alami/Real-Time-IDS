package ids.live

import ids.alerts.AlertManager
import ids.analytics.SecurityAggregations
import ids.common.PredictionSchema
import ids.config.KafkaConfig
import ids.streaming.{IDSStreamingApp,EventParser,EventValidator,KafkaEventSource}
import java.nio.file.{Files,Paths,StandardCopyOption}
import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.functions._
import ids.monitoring.DashboardMetricsBridge

object LiveIDS {
  def main(args:Array[String]):Unit = {
    val base = sys.env("IDS_HDFS_BASE_PATH").stripSuffix("/")
    val local = Paths.get(sys.env("IDS_LIVE_DIR"))
    val broker = KafkaConfig.BOOTSTRAP_SERVERS
    val topic = KafkaConfig.INPUT_TOPIC
    val seconds = sys.env("IDS_TRIGGER_SECONDS").toInt
    require(Set(2,5,10).contains(seconds))
    val trigger = Trigger.ProcessingTime(s"$seconds seconds")
    val spark = SparkSession.builder().master("local[2]").appName("IDS distributed demo")
      .config("spark.sql.shuffle.partitions","4").config("spark.sql.session.timeZone","UTC")
      .config("spark.sql.adaptive.enabled","false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val metricsListener = DashboardMetricsBridge.attach(
      spark = spark,
      runDirectory = local,
      triggerSeconds = seconds
    )
    def atomic(name:String, lines:Iterator[String]):Unit = {
      val tmp=Files.createTempFile(local,"pending-",".tmp")
      val writer=Files.newBufferedWriter(tmp)
      try lines.foreach { line => writer.write(line); writer.newLine() }
      finally writer.close()
      Files.move(tmp,local.resolve(name),StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING)
    }
    try {
      for (name <- Seq("predictions","alerts")) {
        val path = new org.apache.hadoop.fs.Path(base+"/"+name)
        require(path.getFileSystem(spark.sparkContext.hadoopConfiguration).mkdirs(path))
      }
      val raw=KafkaEventSource.read(spark,broker,topic,"latest")
      val valid=EventValidator.validRecords(EventValidator.validate(EventParser.parse(raw)))
      AlertManager.startEvents(valid,base,trigger)
      IDSStreamingApp.start(spark,"models/best_pipeline",broker,topic,"latest",base,trigger)
      AlertManager.startAlerts(spark,base,trigger)
      AlertManager.publish(spark,base,trigger)
      val pred=spark.readStream.schema(PredictionSchema.SCHEMA).parquet(base+"/predictions")
      SecurityAggregations.start(pred,base,30,trigger)
      def mirror(df:DataFrame,name:String):Unit = {
        df.writeStream.queryName("live_"+name).trigger(trigger)
          .option("checkpointLocation",base+"/checkpoints/live_"+name+"_v1")
          .foreachBatch { (batch: DataFrame, id: Long) =>
            import scala.collection.JavaConverters._
            atomic(name+"-"+id+".jsonl",batch.toJSON.toLocalIterator().asScala)
          }.start()
        ()
      }
      mirror(pred.select("event_id","published_at","source_ip","predicted_class","latency_ms","model_name","model_version"),"predictions")
      mirror(spark.readStream.schema(PredictionSchema.ALERT_SCHEMA.add("event_date", org.apache.spark.sql.types.DateType)).parquet(base+"/alerts")
        .select("alert_id","event_id","published_at","source_ip","source_port","destination_ip",
          "destination_port","protocol","attack_probability","model_name","latency_ms"),"alerts")
      val sources=spark.streams.active.filter(q=>Set("ids_predictions","ids_rejected_events","ids_archive_events").contains(q.name))
      require(sources.length==3,"Check query names against Reda's revision")
      sources.foreach(_.processAllAvailable())
      println("IDS LIVE READY | "+broker+" | "+topic+" | "+base+" | "+KafkaConfig.ALERT_TOPIC)
      var last = ""
      while (!spark.streams.awaitAnyTermination(1500L)) {
        val progress=sources.find(_.name=="ids_predictions").get.recentProgress.reverse.find(_.numInputRows>0)
        progress.foreach { p =>
          if (last!=p.json) {
            atomic("progress.json",Iterator(p.json))
            last=p.json
          }
        }
        atomic("heartbeat",Iterator(System.currentTimeMillis().toString))
      }
    } finally {

      spark.streams.active.foreach(
        q => scala.util.Try(q.stop())
      )

      DashboardMetricsBridge.detach(
        spark,
        metricsListener
      )

      spark.stop()
    }
  }
}
