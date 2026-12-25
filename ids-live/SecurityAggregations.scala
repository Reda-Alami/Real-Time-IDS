package ids.analytics

import ids.common.PredictionSchema
import java.nio.file.{Files,Paths}
import java.sql.Timestamp
import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger

/** UTC windows based on replay publication time. Input is the Consumer's prediction log.
  * --snapshot BASE [expectedTotal expectedAttack] includes open windows.
  * --stream BASE [delaySeconds] writes finalized windows only.
  * --self-test runs locally, including a late record and a restart.
  */
object SecurityAggregations {
  private val fields = Seq("event_id","source_ip","published_at","predicted_class")
  private def aggregate(input: DataFrame, delay: Int): DataFrame = {
    val projected = input.select(fields.map(col): _*)
    val timed = if (input.isStreaming)
      projected.withWatermark("published_at",delay.toString + " seconds")
    else projected
    val attack = col("predicted_class") === PredictionSchema.ATTACK_CLASS
    val benign = col("predicted_class") === PredictionSchema.BENIGN_CLASS
    timed.groupBy(window(col("published_at"),"10 seconds"),col("source_ip"))
      .agg(count(lit(1)).as("total"),sum(when(attack,1L).otherwise(0L)).as("attacks"),
        sum(when(benign,1L).otherwise(0L)).as("benign"))
      .select(col("window.start").as("window_start"),col("window.end").as("window_end"),
        col("source_ip"),col("total"),col("attacks"),col("benign"))
      .withColumn("event_date",to_date(col("window_start")))
  }
  private def byWindow(rows: DataFrame): DataFrame =
    rows.groupBy("window_start","window_end").agg(sum("total").as("total"),
      sum("attacks").as("attacks"),sum("benign").as("benign"))
      .withColumn("attack_pct",round(lit(100.0)*col("attacks")/col("total"),2))
      .orderBy("window_start")

  private def snapshot(spark: SparkSession, base: String, expected: Option[(Long,Long)]): Unit = {
    val df = spark.read.parquet(base + "/predictions").select(fields.map(col): _*).cache()
    try {
      val audit = df.agg(count(lit(1)),countDistinct("event_id"),count("published_at"),
        count("source_ip")).first()
      val n = audit.getLong(0)
      require(n > 0 && (1 to 3).forall(i => audit.getLong(i)==n),
        "Empty input, duplicate event_id or missing required metadata")
      val rows = aggregate(df,30)
      val totals = rows.agg(sum("total"),sum("attacks"),sum("benign")).first()
      val attacks = totals.getLong(1)
      val benign = totals.getLong(2)
      require(totals.getLong(0)==n && attacks+benign==n,"Unexpected prediction classes or totals")
      expected.foreach { case (t,a) => require(n==t && attacks==a,
        s"Expected $t predictions and $a attacks, got $n and $attacks") }
      byWindow(rows).show(30,false)
      rows.groupBy("source_ip").agg(sum("attacks").as("attacks"),sum("total").as("total"))
        .filter(col("attacks") > 0).orderBy(desc("attacks"),asc("source_ip")).show(10,false)
      val dest = Paths.get("runtime","security_snapshots").toAbsolutePath
      Files.createDirectories(dest)
      val output = Files.createTempDirectory(dest,"snapshot-").resolve("by_ip")
      rows.orderBy("window_start","source_ip").coalesce(1).write.option("header","true")
        .option("timestampFormat","yyyy-MM-dd'T'HH:mm:ssXXX").csv(output.toUri.toString)
      println("Snapshot CSV directory: " + output)
      println(s"SNAPSHOT SUCCESS | total=$n attacks=$attacks benign=$benign")
    } finally df.unpersist(blocking=true)
  }
  private[ids] def start(input: DataFrame, base: String, delay: Int, trigger: Trigger) = {
    val id = "security_10s_w" + delay + "_v1"
    val out = base + "/aggregations/" + id
    println("Finalized windows: " + out)
    aggregate(input,delay).writeStream.format("parquet").outputMode("append")
      .queryName(id).partitionBy("event_date").option("compression","snappy")
      .option("checkpointLocation",base + "/checkpoints/" + id).trigger(trigger).start(out)
  }
  private def test(spark: SparkSession): Unit = {
    import spark.implicits._
    val base = Files.createTempDirectory("ids-windows-").toUri.toString.stripSuffix("/")
    val src = base + "/predictions"
    def row(id: String,sec: Int,ip: String,kind: String) =
      (id,ip,new Timestamp(1735689600000L+sec.toLong*1000L),kind)
    val initial = Seq(row("a",1,"192.0.2.1","ATTACK"),row("b",9,"192.0.2.1","BENIGN"),
      row("c",10,"192.0.2.2","ATTACK")).toDF(fields: _*)
    val w = byWindow(aggregate(initial,30)).collect()
    require(w.length==2 && w(0).getAs[Long]("total")==2L &&
      w(1).getAs[Long]("attacks")==1L,"10-second boundary failed")
    val schema = initial.schema
    def cycle(batch: DataFrame): Unit = {
      batch.coalesce(1).write.mode("append").parquet(src)
      val input = spark.readStream.schema(schema).parquet(src)
      val q = start(input,base,30,Trigger.AvailableNow())
      try require(q.awaitTermination(90000L),"Timeout in window test") finally q.stop()
    }
    cycle(initial)
    cycle(Seq(row("advance",65,"192.0.2.3","BENIGN")).toDF(fields: _*))
    cycle(Seq(row("late",4,"192.0.2.1","ATTACK"),row("advance2",75,"192.0.2.3","BENIGN")).toDF(fields: _*))
    val result = spark.read.parquet(base + "/aggregations/security_10s_w30_v1")
    val totals = result.agg(count(lit(1)),sum("total"),sum("attacks")).first()
    require(totals.getLong(0)==2L && totals.getLong(1)==3L && totals.getLong(2)==2L,
      "Unexpected closed windows after restart and late event")
    println("SECURITY AGGREGATIONS SELF-TEST SUCCESS")
  }
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("IDS security indicators").master("local[2]")
      .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","4")
      .config("spark.sql.adaptive.enabled","false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      args.toList match {
        case List("--self-test") => test(spark)
        case List("--snapshot",base) => snapshot(spark,base.stripSuffix("/"),None)
        case List("--snapshot",base,n,a) => snapshot(spark,base.stripSuffix("/"),Some((n.toLong,a.toLong)))
        case "--stream" :: path :: rest if rest.length <= 1 =>
          val delay = rest.headOption.map(_.toInt).getOrElse(30)
          require(delay > 0)
          val base = path.stripSuffix("/")
          val input = spark.readStream.schema(PredictionSchema.SCHEMA).parquet(base+"/predictions")
          val q = start(input,base,delay,Trigger.ProcessingTime("5 seconds"))
          try q.awaitTermination() finally q.stop()
        case _ => sys.error("Use --self-test, --snapshot BASE [total attacks] or --stream BASE [delaySeconds]")
      }
    } finally spark.stop()
  }
}
