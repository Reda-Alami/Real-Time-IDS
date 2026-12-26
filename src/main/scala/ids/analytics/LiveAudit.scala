package ids.analytics

import ids.common.PredictionSchema
import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions._
import java.nio.file.Paths

/** Read-only audit for one completed replay. Run from the project root. */
object LiveAudit {
  def main(args: Array[String]): Unit = {
    require(args.length == 4, "LiveAudit <HDFS base> <bootstrap> <expected events> <expected attacks>")
    val base = args(0).stripSuffix("/")
    val run = base.split("/").last
    require(run.matches("[a-zA-Z0-9_-]+"))
    val total = args(2).toInt
    val attacks = args(3).toInt
    require(total > 0 && total <= 10000 && attacks >= 0 && attacks <= total)
    val spark = SparkSession.builder().appName("IDS read-only audit").master("local[2]")
      .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","4")
      .config("spark.ui.enabled","false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      def parquet(name:String):DataFrame = spark.read.parquet(base+"/"+name)
      def mirror(name:String):DataFrame = spark.read.json(
        Paths.get("runtime","ids-live",run).toAbsolutePath.toUri.toString.stripSuffix("/")+"/"+name+"-*.jsonl")
      def check(ok:Boolean,label:String):Unit = {
        println("AUDIT "+label+" | "+(if(ok) "OK" else "FAILED"))
        require(ok,label)
      }
      def unique(df:DataFrame,label:String):Set[String] = {
        val rows=df.select("event_id").limit(total+1).collect().map(_.getString(0))
        check(rows.length==total && rows.toSet.size==total && !rows.contains(null),label+" unique events="+rows.length)
        rows.toSet
      }
      val p=parquet("predictions").cache()
      val events=unique(parquet("events"),"HDFS events")
      check(unique(p,"HDFS predictions")==events,"HDFS event IDs match predictions")
      val local=mirror("predictions")
      check(unique(local,"Dashboard")==events,"Dashboard IDs match HDFS")
      val rejected=spark.read.schema(PredictionSchema.REJECTED_SCHEMA).parquet(base+"/rejected").count()
      check(rejected==0L,"HDFS rejected="+rejected)
      val bad=p.filter(col("predicted_class")==="ATTACK")
      val good=p.filter(col("predicted_class")==="BENIGN").count()
      val expected=bad.select("event_id").collect().map(_.getString(0)).toSet
      check(expected.size==attacks && good==total-attacks,"ATTACK="+expected.size+" BENIGN="+good)
      check(local.filter(col("predicted_class")==="ATTACK").select("event_id").collect().map(_.getString(0)).toSet==expected,
        "Dashboard ATTACK IDs match HDFS")
      def pairs(df:DataFrame,label:String):Map[String,String] = {
        val rows=df.select("event_id","alert_id").limit(total+1).collect().map(r => (r.getString(0),r.getString(1)))
        val mapping=rows.toMap
        check(rows.length==attacks && mapping.keySet==expected && mapping.values.toSet.size==attacks &&
          mapping.values.forall(x=>x!=null && x.nonEmpty),label+" alerts="+rows.length)
        mapping
      }
      val archived=pairs(parquet("alerts"),"HDFS")
      if(attacks>0) check(pairs(mirror("alerts"),"Dashboard")==archived,"Dashboard alert IDs match HDFS")
      val deadline=p.agg(max("published_at")).first().getTimestamp(0).getTime-30000L
      val keys=Seq("window_start","window_end","source_ip","total","attacks","benign").map(col)
      val wanted=p.groupBy(window(col("published_at"),"10 seconds"),col("source_ip"))
        .agg(count(lit(1)).as("total"),sum(col("prediction").cast("long")).as("attacks"))
        .selectExpr("window.start as window_start","window.end as window_end","source_ip","total","attacks","total-attacks as benign")
        .filter(col("window_end")<=lit(new java.sql.Timestamp(deadline)))
      val closed=wanted.select("window_start").distinct().count()
      if(closed>0){
        val actual=parquet("aggregations/security_10s_w30_v1").select(keys:_*)
        check(actual.exceptAll(wanted).count()==0 && wanted.exceptAll(actual).count()==0,"Closed windows="+closed)
      } else println("AUDIT no eligible closed window")
      def kafka(topic:String):DataFrame=spark.read.format("kafka")
        .option("kafka.bootstrap.servers",args(1)).option("subscribe",topic)
        .option("startingOffsets","earliest").option("endingOffsets","latest").load()
        .selectExpr("CAST(key AS STRING) AS k","CAST(value AS STRING) AS v")
        .withColumn("event_id",get_json_object(col("v"),"$.event_id"))
      val ids=events.toSeq
      val input=kafka("network-events").filter(col("event_id").isin(ids:_*) || col("k").isin(ids:_*))
      val output=kafka("intrusion-alerts").withColumn("alert_id",get_json_object(col("v"),"$.alert_id"))
        .filter(col("event_id").isin(ids:_*) || col("k").isin(archived.values.toSeq:_*))
      val sent=output.limit(total+1).collect()
      println("AUDIT retained Kafka alerts for this session="+sent.length)
      check(sent.length==attacks && sent.map(_.getAs[String]("event_id")).toSet==expected &&
        sent.forall { r =>
          val id=r.getAs[String]("alert_id")
          id==r.getAs[String]("k") && archived.get(r.getAs[String]("event_id")).contains(id)
        },"Kafka alert keys and IDs match HDFS")
      val received=input.limit(total+1).collect()
      check(received.length==total && received.map(_.getAs[String]("event_id")).toSet==events &&
        received.forall(r=>r.getAs[String]("event_id")==r.getAs[String]("k")),"Kafka input IDs="+received.length)
      println("LIVE AUDIT SUCCESS | "+run)
    } finally spark.stop()
  }
}
