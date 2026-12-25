package ids.producer

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import java.util.concurrent.locks.LockSupport
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import ids.common.EventSchema
import ids.config.{KafkaConfig, ProjectConfig}
import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerRecord, RecordMetadata}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DoubleType, IntegerType, StringType}

/** Prepare validation rows before measuring throughput. No Test or ground truth in messages.
  * --dry-run 10  or  --send 1000 50 experiment01
  * Use a different run ID for each independent experiment. Reuse it to reproduce keys.
  */
object NetworkEventProducer {
  private val mapper = new ObjectMapper()
  private val schema = EventSchema.SCHEMA
  private val payload = schema.fields.filterNot(f =>
    Set("event_id","published_at","schema_version").contains(f.name))
  private val nullable = EventSchema.NULLABLE_FEATURES.toSet

  private def check(o: ObjectNode): Unit = {
    require(o.size() == schema.fields.length && !o.has("label") && !o.has("binary_label"))
    schema.fields.foreach { f =>
      val v = o.get(f.name)
      require(v != null, "Missing " + f.name)
      if (v.isNull) require(nullable.contains(f.name), "Null " + f.name)
      else f.dataType match {
        case DoubleType => require(v.isNumber && java.lang.Double.isFinite(v.asDouble()), f.name)
        case IntegerType =>
          val max = if (f.name == "protocol") 255 else 65535
          require(v.isIntegralNumber && v.asLong() >= 0L && v.asLong() <= max, f.name)
        case StringType => require(v.isTextual && v.asText().trim.nonEmpty, f.name)
        case _ => require(f.name == "published_at" && v.isTextual)
      }
    }
    require(o.get("schema_version").asText() == EventSchema.SCHEMA_VERSION)
    Instant.parse(o.get("published_at").asText())
    ()
  }

  private def event(line: String, run: String, at: Instant): ObjectNode = {
    val o = mapper.readTree(line).asInstanceOf[ObjectNode]
    val key = UUID.nameUUIDFromBytes((run + "|" + line).getBytes(UTF_8)).toString
    o.put("schema_version", EventSchema.SCHEMA_VERSION)
    o.put("event_id", key)
    o.put("published_at", at.toString)
    o
  }

  private def prepare(n: Int, run: String, file: java.nio.file.Path, dry: Boolean): Unit = {
    val spark = SparkSession.builder().appName("IDS validation replay").master("local[2]")
      .config("spark.sql.shuffle.partitions","8").config("spark.sql.session.timeZone","UTC")
      .config("spark.sql.jsonGenerator.ignoreNullFields","false").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try {
      val df = spark.read.parquet(ProjectConfig.VALIDATION_DATA_PATH)
      val missing = payload.map(_.name).filterNot(df.columns.contains)
      require(missing.isEmpty, "Missing validation columns: " + missing.mkString(","))
      val fields = payload.map { f =>
        val c = col(f.name).cast(f.dataType)
        if (nullable.contains(f.name)) {
          when(c.isNull || isnan(c) || abs(c) === lit(Double.PositiveInfinity),
            lit(null).cast(DoubleType)).otherwise(c).as(f.name)
        } else c.as(f.name)
      }
      // Order of this local snapshot is preserved in the temporary replay file.
      val rows = df.select(fields: _*).limit(n).toJSON.toLocalIterator()
      val out = Files.newBufferedWriter(file, UTF_8)
      var count = 0
      var first = ""
      val seen = scala.collection.mutable.HashSet.empty[String]
      try {
        while (rows.hasNext) {
          val line = rows.next()
          val o = event(line, run, Instant.now())
          check(o)
          require(seen.add(o.get("event_id").asText()), "Duplicate event in this replay")
          if (count == 0) first = o.toString
          out.write(line)
          out.newLine()
          count += 1
        }
      } finally out.close()
      require(count == n, "Only " + count + " validation rows available")
      val parsed = spark.range(1).select(from_json(lit(first),schema).as("e")).select("e.*").first()
      EventSchema.REQUIRED_COLUMNS.foreach(k => require(!parsed.isNullAt(parsed.fieldIndex(k)), k))
      println("Preflight OK | rows=" + count + " | fields=" + schema.fields.length +
        " | first event_id=" + parsed.getAs[String]("event_id"))
      if (dry) println("DRY RUN SUCCESS | 0 Kafka messages")
    } finally spark.stop()
  }

  private def publish(file: java.nio.file.Path, n: Int, rate: Int, run: String): Unit = {
    val topic = KafkaConfig.INPUT_TOPIC
    val producer = new KafkaProducer[String,String](KafkaConfig.producerProperties())
    val ack = new AtomicLong(0L)
    val failure = new AtomicReference[Exception]()
    val callback = new Callback {
      override def onCompletion(meta: RecordMetadata, error: Exception): Unit = {
        if (error == null) ack.incrementAndGet() else failure.compareAndSet(null,error)
        ()
      }
    }
    val in = Files.newBufferedReader(file,UTF_8)
    try {
      println("Broker=" + KafkaConfig.BOOTSTRAP_SERVERS + " | topic=" + topic +
        " | partitions=" + producer.partitionsFor(topic).size() + " | run=" + run)
      val start = System.nanoTime()
      val interval = 1000000000L / rate
      var next = start
      var sent = 0
      while (sent < n) {
        val line = in.readLine()
        require(line != null, "Unexpected end of replay")
        while (next > System.nanoTime()) {
          LockSupport.parkNanos(next - System.nanoTime())
          if (Thread.interrupted()) throw new InterruptedException("Replay interrupted")
        }
        if (failure.get() != null) throw failure.get()
        val o = event(line,run,Instant.now())
        producer.send(new ProducerRecord[String,String](topic,o.get("event_id").asText(),o.toString),callback)
        sent += 1
        next = math.max(next + interval, System.nanoTime())
      }
      producer.flush()
      if (failure.get() != null) throw failure.get()
      require(ack.get() == n.toLong, "Missing acknowledgements")
      val elapsed = (System.nanoTime()-start)/1e9
      println("ACK=" + ack.get() + "/" + n + " | elapsed_s=" + elapsed +
        " | observed_events_per_s=" + n/elapsed)
    } finally {
      try in.close() finally producer.close()
    }
  }

  private def selfTest(): Unit = {
    val sample = mapper.createObjectNode()
    payload.foreach { f =>
      if (nullable.contains(f.name)) sample.putNull(f.name)
      else f.dataType match {
        case StringType => sample.put(f.name,"sample")
        case IntegerType => sample.put(f.name,6)
        case DoubleType => sample.put(f.name,1.0)
        case other => sys.error("Unexpected payload type: " + other)
      }
    }
    def build(run: String, at: Instant) = event(sample.toString,run,at)
    val a = build("a",Instant.EPOCH)
    check(a)
    require(a.get("event_id") == build("a",Instant.now()).get("event_id"))
    require(a.get("event_id") != build("b",Instant.EPOCH).get("event_id"))
    def rejected(o: ObjectNode): Boolean = scala.util.Try(check(o)).isFailure
    require(rejected(build("a",Instant.EPOCH).put("source_port",65536)))
    require(rejected(build("a",Instant.EPOCH).put("label","BENIGN")))
    require(rejected(build("a",Instant.EPOCH).putNull("flow_id")))
    require(rejected(build("a",Instant.EPOCH).put("protocol",-1)))
    println("PRODUCER SELF-TEST SUCCESS")
  }

  def main(args: Array[String]): Unit = {
    if (args.toList == List("--self-test")) { selfTest(); return }
    val (dry,n,rate,run) = args.toList match {
      case List("--dry-run",count) => (true,count.toInt,1,"preview")
      case List("--send",count,r,id) => (false,count.toInt,r.toInt,id)
      case _ => sys.error("Expected --dry-run 10 or --send 1000 50 run01")
    }
    require(n >= 1 && n <= 393150 && rate >= 1 && rate <= 100000)
    require(run.matches("[A-Za-z0-9_-]{1,64}"))
    val root = Files.createDirectories(Paths.get("runtime","replay"))
    val file = Files.createTempFile(root,"validation-", ".jsonl")
    try {
      prepare(n,run,file,dry)
      if (!dry) publish(file,n,rate,run)
    } finally Files.deleteIfExists(file)
  }
}
