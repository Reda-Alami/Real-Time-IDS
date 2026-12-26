#!/usr/bin/env bash
# Local integration smoke test. No checkout, merge, push or deletion of existing data.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
repo=$PWD
reda=d57d169
ours=aa8b1cc
for rev in "$ours" "$reda"; do git rev-parse --verify "$rev^{commit}" >/dev/null; done
for cmd in sbt python3 hdfs; do command -v "$cmd" >/dev/null || { echo "Missing $cmd"; exit 1; }; done
topics="${KAFKA_HOME:?Set KAFKA_HOME}/bin/kafka-topics.sh"
test -x "$topics" || { echo "Missing $topics"; exit 1; }
for f in src/main/scala/ids/analytics/SecurityAggregations.scala models/best_pipeline/manifest.json models/best_pipeline/stages data/processed/validation; do
  test -e "$f" || { echo "Missing $repo/$f"; exit 1; }
done
export IDS_KAFKA_SERVERS=localhost:9092
"$topics" --bootstrap-server "$IDS_KAFKA_SERVERS" --list >/dev/null
fs=$(hdfs getconf -confKey fs.defaultFS)
case "$fs" in hdfs://master:9000|hdfs://localhost:9000|hdfs://127.0.0.1:9000) ;; *) echo "Check local HDFS address: $fs"; exit 1;; esac
hdfs dfs -ls "$fs/" >/dev/null
mkdir -p runtime
dir=$(mktemp -d "$repo/runtime/ids-it-XXXXXXXX")
run="ids-$(date +%Y%m%d-%H%M%S)-${dir##*-}"
export IDS_HDFS_BASE_PATH="$fs/ids/integration/$run"
export IDS_IT_VALIDATION="$repo/data/processed/validation"
export IDS_IT_INPUT="network-events-$run"
export IDS_IT_ALERT="intrusion-alerts-$run"
exec > >(tee "$dir/integration.log") 2>&1
echo "Run: $run | files: $dir"
echo "HDFS: $IDS_HDFS_BASE_PATH"
echo "Topics: $IDS_IT_INPUT $IDS_IT_ALERT"
git archive "$reda" build.sbt project .jvmopts src/main | tar -xf - -C "$dir"
git archive "$ours" src/main/scala/ids/alerts/AlertManager.scala src/main/scala/ids/producer/NetworkEventProducer.scala | tar -xf - -C "$dir"
cd "$dir"
mkdir -p models src/main/scala/ids/analytics
cp "$repo/src/main/scala/ids/analytics/SecurityAggregations.scala" src/main/scala/ids/analytics/
cp -R "$repo/models/best_pipeline" models/
# Only change the private test copy. Keep production topic names and code intact.
python3 - <<'PY'
from pathlib import Path
import os
root=Path("src/main/scala/ids")
def patch(file,a,b):
 p=root/file
 s=p.read_text()
 if s.count(a)!=1: raise SystemExit("Check the interface in "+str(p)+": "+a)
 p.write_text(s.replace(a,b))
patch("config/KafkaConfig.scala","ProjectConfig.NETWORK_EVENTS_TOPIC",'"'+os.environ["IDS_IT_INPUT"]+'"')
patch("config/KafkaConfig.scala","ProjectConfig.INTRUSION_ALERTS_TOPIC",'"'+os.environ["IDS_IT_ALERT"]+'"')
patch("analytics/SecurityAggregations.scala","private def start(","private[ids] def start(")
patch("alerts/AlertManager.scala","private def publish(","private[alerts] def publish(")
patch("producer/NetworkEventProducer.scala","spark.read.parquet(ProjectConfig.VALIDATION_DATA_PATH)",'spark.read.parquet(java.nio.file.Paths.get("sample").toAbsolutePath.toUri.toString)')
PY
cat > src/main/scala/ids/alerts/IntegrationCheck.scala <<'SCALA'
package ids.alerts

import ids.config.KafkaConfig
import ids.analytics.SecurityAggregations
import ids.common.PredictionSchema
import ids.streaming.{IDSStreamingApp, EventParser, EventValidator, KafkaEventSource}
import java.nio.file.Paths
import org.apache.spark.sql.{DataFrame,SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

object IntegrationCheck {
  private def drain(q: StreamingQuery): Unit = try {
    require(q.awaitTermination(180000L), "Timeout " + q.name)
  } finally { if (q.isActive) q.stop() }

  private def assertIDs(df: DataFrame, expected: Set[String], name: String): Unit = {
    val ids = df.select("event_id").collect().map(_.getString(0))
    require(!ids.contains(null) && ids.length == expected.size && ids.toSet == expected,
      name + " missing, extra or duplicate IDs: " + ids.length + "/" + expected.size)
    println(name + " OK: " + ids.length)
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local[2]").appName("IDS isolated integration")
      .config("spark.sql.shuffle.partitions","4").config("spark.sql.session.timeZone","UTC")
      .config("spark.sql.adaptive.enabled","false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val base = sys.env("IDS_HDFS_BASE_PATH")
      val broker = KafkaConfig.BOOTSTRAP_SERVERS
      val topic = KafkaConfig.INPUT_TOPIC
      require(topic == sys.env("IDS_IT_INPUT") && KafkaConfig.ALERT_TOPIC == sys.env("IDS_IT_ALERT"))
      if (args.head == "sample") {
        val data = spark.read.parquet(Paths.get(sys.env("IDS_IT_VALIDATION")).toUri.toString)
        val sample = data.filter(col("binary_label") === 0.0).limit(300)
          .unionByName(data.filter(col("binary_label") === 1.0).limit(300))
          .drop("label","binary_label").orderBy(rand(42L))
        sample.coalesce(1).write.parquet(Paths.get("sample").toAbsolutePath.toUri.toString)
        println("Validation sample prepared without labels")
        return
      }
      require(args.head == "verify")
      def kafka(t: String): DataFrame = spark.read.format("kafka")
        .option("kafka.bootstrap.servers",broker).option("subscribe",t)
        .option("startingOffsets","earliest").option("endingOffsets","latest").load()
        .selectExpr("CAST(key AS STRING) AS k","CAST(value AS STRING) AS v")
      val input = kafka(topic).collect()
      require(input.length == 600, "Expected 600 events in isolated Kafka topic")
      val ids = input.map(_.getString(0)).toSet
      require(ids.size == 600 && !ids.contains(null), "Invalid keys")
      val json = new com.fasterxml.jackson.databind.ObjectMapper()
      input.foreach { r =>
        val obj = json.readTree(r.getString(1))
        require(obj.size()==86 && !obj.has("label") && !obj.has("binary_label") &&
          obj.path("event_id").asText()==r.getString(0))
      }
      val trigger = Trigger.AvailableNow()
      val raw = KafkaEventSource.read(spark,broker,topic,"earliest")
      val valid = EventValidator.validRecords(EventValidator.validate(EventParser.parse(raw)))
      drain(AlertManager.startEvents(valid,base,trigger))
      val qs = IDSStreamingApp.start(spark,"models/best_pipeline",broker,topic,"earliest",base,trigger)
      try qs.awaitCompletion(180000L) finally qs.stop()
      def parquet(name: String): DataFrame = spark.read.parquet(base+"/"+name)
      assertIDs(parquet("events"),ids,"Events")
      val predictions = parquet("predictions")
      assertIDs(predictions,ids,"Predictions")
      val rejected = spark.read.schema(PredictionSchema.REJECTED_SCHEMA).parquet(base+"/rejected").count()
      require(rejected == 0L,"Unexpected rejections: " + rejected)
      val attacks = predictions.filter(col("prediction") === 1.0).select("event_id")
        .collect().map(_.getString(0)).toSet
      require(attacks.nonEmpty && attacks.size < 600,"Need at least one predicted attack and one benign flow")
      def alertsCycle(): Unit = {
        drain(AlertManager.startAlerts(spark,base,trigger))
        drain(AlertManager.publish(spark,base,trigger))
        val archived = parquet("alerts")
        assertIDs(archived,attacks,"HDFS alerts")
        val published = kafka(KafkaConfig.ALERT_TOPIC)
          .select(col("k"),from_json(col("v"),PredictionSchema.ALERT_SCHEMA).as("a"))
          .select("k","a.*")
        assertIDs(published,attacks,"Kafka alerts")
        val pairs = archived.select("event_id","alert_id").collect()
          .map(r => r.getString(0) -> r.getString(1)).toMap
        require(pairs.values.toSet.size == attacks.size)
        published.collect().foreach { r =>
          val key = r.getAs[String]("k")
          require(key != null && key == r.getAs[String]("alert_id") &&
            key == pairs(r.getAs[String]("event_id")) &&
            r.getAs[String]("predicted_class") == PredictionSchema.ATTACK_CLASS)
        }
      }
      alertsCycle()
      println("Restarting alert queries with the same checkpoints")
      alertsCycle()
      // Batch oracle independent of Spark's streaming window expression.
      val cutoff = predictions.agg(max(col("published_at"))).first().getTimestamp(0).getTime - 30000L
      val expected = predictions.withColumn("start_s",floor(col("published_at").cast("long") / 10L) * 10L)
        .withColumn("end_s",col("start_s") + 10L).filter(col("end_s") * 1000L <= lit(cutoff))
        .groupBy("start_s","end_s","source_ip")
        .agg(count(lit(1)).as("total"),sum(when(col("prediction") === 1.0,1L).otherwise(0L)).as("attacks"),
          sum(when(col("prediction") === 0.0,1L).otherwise(0L)).as("benign"))
      val closed = expected.select("start_s").distinct().count()
      require(closed > 0, "No eligible windows; check producer timing")
      def checkWindows(): Unit = {
        val stream = spark.readStream.schema(PredictionSchema.SCHEMA).parquet(base+"/predictions")
        drain(SecurityAggregations.start(stream,base,30,Trigger.AvailableNow()))
        val observed = parquet("aggregations/security_10s_w30_v1")
          .selectExpr("cast(window_start as bigint) as start_s","cast(window_end as bigint) as end_s",
            "source_ip","total","attacks","benign")
        require(expected.exceptAll(observed).count() == 0L, "Missing or incorrect window rows")
        require(observed.exceptAll(expected).count() == 0L, "Extra or duplicate window rows")
        println("Closed windows verified: " + closed + " | watermark=" + java.time.Instant.ofEpochMilli(cutoff))
      }
      checkWindows()
      println("Restarting security aggregation with the same checkpoint")
      checkWindows()
      println("WINDOWS SUCCESS | 10s windows | 30s watermark | restart OK")
      println("IDS INTEGRATION SUCCESS | messages=600 predictions=600 rejected=0 alerts=" + attacks.size)
    } finally spark.stop()
  }
}
SCALA
sbt compile "runMain ids.alerts.IntegrationCheck sample"
for t in "$IDS_IT_INPUT" "$IDS_IT_ALERT"; do
  "$topics" --bootstrap-server "$IDS_KAFKA_SERVERS" --create --topic "$t" --partitions 3 --replication-factor 1
done
sbt "runMain ids.producer.NetworkEventProducer --send 600 10 $run" "runMain ids.alerts.IntegrationCheck verify"
echo "Log: $dir/integration.log"
echo "HDFS: $IDS_HDFS_BASE_PATH"
