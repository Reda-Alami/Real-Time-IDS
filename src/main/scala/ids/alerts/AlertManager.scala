package ids.alerts

import ids.common.{EventSchema, PredictionSchema}
import ids.config.{KafkaConfig, ProjectConfig}
import java.nio.file.{Files, Paths}
import java.sql.Timestamp
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types.{DoubleType, IntegerType, LongType, StringType, TimestampType}

/** Separate application consuming the committed prediction files.
  * --self-test uses a temporary local directory only.
  * --run [base] reads existing and future predictions from base/predictions.
  * Reuse checkpoints for recovery. Kafka delivery is at least once.
  */
object AlertManager {
  private def alerts(predictions: DataFrame): DataFrame = {
    val fields = PredictionSchema.ALERT_SCHEMA.fieldNames.map(n => col(n))
    predictions.filter(col("predicted_class") === PredictionSchema.ATTACK_CLASS &&
      col("prediction") === 1.0)
      .withColumn("alert_id", sha2(to_json(struct(col("event_id"), col("model_name"),
        col("model_version"))),256))
      .withColumn("intrusion_type", lit(PredictionSchema.UNKNOWN_INTRUSION_TYPE))
      .select(fields: _*)
  }

  private def messages(df: DataFrame): DataFrame = {
    val fields = PredictionSchema.ALERT_SCHEMA.fieldNames.map(n => col(n))
    df.select(col("alert_id").as("key"),to_json(struct(fields: _*),
      Map("timeZone" -> "UTC","ignoreNullFields" -> "false")).as("value"))
  }

  private def archive(df: DataFrame, base: String, name: String, trigger: Trigger): StreamingQuery =
    df.withColumn("event_date",to_date(col("published_at"))).writeStream
      .queryName("ids_archive_" + name).format("parquet").outputMode("append")
      .option("compression","snappy").partitionBy("event_date")
      .option("checkpointLocation",base + "/checkpoints/" + name + "_archive_v1")
      .trigger(trigger).start(base + "/" + name)

  // Integration hook for the validated stream returned by EventValidator.validRecords.
  // Start this exactly once in the Consumer app and stop the returned query on shutdown.
  def startEvents(validEvents: DataFrame, base: String, trigger: Trigger): StreamingQuery = {
    val fields = EventSchema.SCHEMA.fieldNames.map(n => col(n))
    archive(validEvents.select(fields: _*),base.stripSuffix("/"),"events",trigger)
  }

  def startAlerts(spark: SparkSession, base: String, trigger: Trigger): StreamingQuery = {
    val predictions = spark.readStream.schema(PredictionSchema.SCHEMA)
      .option("maxFilesPerTrigger",32).parquet(base + "/predictions")
    archive(alerts(predictions),base,"alerts",trigger)
  }

  private def readAlerts(spark: SparkSession, base: String): DataFrame =
    spark.readStream.schema(
        PredictionSchema.ALERT_SCHEMA.add(
          "event_date",
          org.apache.spark.sql.types.DateType
        )
      )
      .option("maxFilesPerTrigger",32).parquet(base + "/alerts")

  private[ids] def publish(spark: SparkSession, base: String, trigger: Trigger): StreamingQuery =
    messages(readAlerts(spark,base)).writeStream.format("kafka")
      .queryName("ids_publish_alerts").outputMode("append")
      .option("kafka.bootstrap.servers",KafkaConfig.BOOTSTRAP_SERVERS)
      .option("topic",KafkaConfig.ALERT_TOPIC)
      .option("kafka.acks","all")
      .option("checkpointLocation",base + "/checkpoints/alerts_kafka_v1")
      .trigger(trigger).start()

  private def selfTest(spark: SparkSession): Unit = {
    val root = Files.createTempDirectory("ids-alerts-")
    val base = root.toUri.toString.stripSuffix("/")
    println("Local test directory: " + root)
    val schema = PredictionSchema.SCHEMA
    val stamp = Timestamp.from(java.time.Instant.parse("2026-12-25T11:23:39Z"))
    def sample(id: String, attack: Boolean): Row = Row.fromSeq(schema.fields.toSeq.map { f =>
      f.name match {
        case "event_id" => id
        case "prediction" => if (attack) 1.0 else 0.0
        case "predicted_class" => if (attack) PredictionSchema.ATTACK_CLASS else PredictionSchema.BENIGN_CLASS
        case "attack_probability" => if (attack) 0.91 else 0.12
        case "source_ip" => "192.0.2.1"
        case "destination_ip" => "192.0.2.2"
        case "model_name" => "decision_tree"
        case "model_version" => "1.0.0"
        case "schema_version" => "1.0"
        case _ => f.dataType match {
          case TimestampType => stamp
          case LongType => 10L
          case IntegerType => 6
          case StringType => "sample"
          case DoubleType => 0.0
          case other => sys.error("Unexpected type " + other)
        }
      }
    })
    def append(rows: Seq[Row]): Unit =
      spark.createDataFrame(spark.sparkContext.parallelize(rows,1),schema)
        .write.mode("append").parquet(base + "/predictions")
    def drain(q: StreamingQuery): Unit = try {
      require(q.awaitTermination(90000L),"Local test timeout")
    } finally { if (q.isActive) q.stop() }
    def cycle(expected: Set[String]): String = {
      drain(startAlerts(spark,base,Trigger.AvailableNow()))
      // Use a local file output in place of the Kafka broker for this test.
      drain(messages(readAlerts(spark,base)).writeStream.format("parquet")
        .option("checkpointLocation",base + "/checkpoints/mock")
        .trigger(Trigger.AvailableNow()).start(base + "/mock"))
      val rows = spark.read.parquet(base + "/mock")
        .select(col("key"),from_json(col("value"),PredictionSchema.ALERT_SCHEMA).as("a"))
        .select("key","a.*").collect()
      require(rows.length == expected.size && rows.map(_.getAs[String]("event_id")).toSet == expected)
      rows.foreach { r =>
        require(r.getAs[String]("key") == r.getAs[String]("alert_id"))
        require(r.getAs[String]("intrusion_type") == PredictionSchema.UNKNOWN_INTRUSION_TYPE)
        require(r.getAs[Double]("prediction") == 1.0)
      }
      rows.find(_.getAs[String]("event_id")=="a1").get.getAs[String]("key")
    }
    append(Seq(sample("b1",false),sample("a1",true),sample("b2",false)))
    val first = cycle(Set("a1"))
    require(first.length == 64 && Files.isDirectory(root.resolve("alerts/event_date=2026-12-25")))
    require(cycle(Set("a1")) == first,"Restart changed first alert")
    append(Seq(sample("a2",true)))
    require(cycle(Set("a1","a2")) == first)
    println("ALERT SELF-TEST SUCCESS | 4 predictions | 2 alerts | local restart OK")
  }

  def main(args: Array[String]): Unit = {
    val test = args.toList == List("--self-test")
    require(test || (args.headOption.contains("--run") && args.length <= 2),
      "Use --self-test or --run [hdfsBasePath]")
    val spark = SparkSession.builder().appName("IDS Alert Manager").master("local[2]")
      .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","4")
      .config("spark.sql.adaptive.enabled","false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      if (test) selfTest(spark)
      else {
        val base = args.lift(1).getOrElse(ProjectConfig.HDFS_BASE_PATH).stripSuffix("/")
        require(base.nonEmpty,"Missing HDFS base")
        val pred = new org.apache.hadoop.fs.Path(base + "/predictions")
        val fs = pred.getFileSystem(spark.sparkContext.hadoopConfiguration)
        require(fs.exists(pred),"Start the Consumer first. Missing " + pred)
        require(fs.mkdirs(new org.apache.hadoop.fs.Path(base + "/alerts")), "Cannot create alerts directory")
        val trigger = Trigger.ProcessingTime(ProjectConfig.TRIGGER_INTERVAL)
        val saved = startAlerts(spark,base,trigger)
        try {
          val sent = publish(spark,base,trigger)
          try {
            println("Alerts: " + base + "/alerts -> " + KafkaConfig.ALERT_TOPIC)
            spark.streams.awaitAnyTermination()
          } finally sent.stop()
        } finally saved.stop()
      }
    } finally spark.stop()
  }
}
