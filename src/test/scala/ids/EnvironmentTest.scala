package ids

import ids.config.{ProjectConfig, SparkConfig}

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator

object EnvironmentTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkConfig.createSession(
      "IDS Environment Test"
    )

    import spark.implicits._

    try {

      println("\n====================================")
      println("REAL-TIME IDS - ENVIRONMENT TEST")
      println("====================================")

      println(s"Spark version: ${spark.version}")

      println(
        s"Scala version: ${util.Properties.versionNumberString}"
      )

      println(
        s"Java version: ${System.getProperty("java.version")}"
      )

      println(s"Spark master: ${spark.sparkContext.master}")

      // 1. Synthetic network events

      val dataset = Seq(
        (1000.0, 10.0, 5.0, 0.0),
        (1500.0, 15.0, 8.0, 0.0),
        (2000.0, 20.0, 10.0, 0.0),
        (2500.0, 25.0, 12.0, 0.0),

        (100.0, 500.0, 450.0, 1.0),
        (150.0, 600.0, 550.0, 1.0),
        (200.0, 700.0, 650.0, 1.0),
        (250.0, 800.0, 750.0, 1.0)

      ).toDF(
        "flow_duration",
        "total_fwd_packets",
        "total_backward_packets",
        "binary_label"
      )

      println("\n1. SPARK SQL TEST")

      dataset.show(false)

      dataset.printSchema()

      dataset.groupBy("binary_label").count().show()

      require(dataset.count() == 8)

      println("Spark SQL: SUCCESS")

      // 2. Feature Engineering

      val assembler = new VectorAssembler()

        .setInputCols(Array(
          "flow_duration",
          "total_fwd_packets",
          "total_backward_packets"
        ))

        .setOutputCol(ProjectConfig.FEATURES_COL)

      // 3. Logistic Regression

      val classifier = new LogisticRegression()

        .setLabelCol(ProjectConfig.LABEL_COL)

        .setFeaturesCol(ProjectConfig.FEATURES_COL)

        .setMaxIter(10)

        .setRegParam(0.01)

      // 4. Machine Learning Pipeline

      val pipeline = new Pipeline()

        .setStages(Array(assembler, classifier))

      println("\n2. SPARK MLLIB TEST")

      val model = pipeline.fit(dataset)

      val predictions = model.transform(dataset)

      predictions.select(
        "binary_label",
        "features",
        "prediction",
        "probability"
      ).show(false)

      // 5. Evaluation

      val evaluator =
        new MulticlassClassificationEvaluator()

          .setLabelCol(ProjectConfig.LABEL_COL)

          .setPredictionCol(ProjectConfig.PREDICTION_COL)

          .setMetricName("accuracy")

      val accuracy = evaluator.evaluate(predictions)

      println(f"Smoke test accuracy: ${accuracy * 100}%.2f%%")

      require(predictions.count() == dataset.count())

      println("Spark MLlib: SUCCESS")

      // 6. Kafka dependency verification

      println("\n3. KAFKA DEPENDENCY TEST")

      Class.forName(
        "org.apache.kafka.clients.producer.KafkaProducer"
      )

      Class.forName(
        "org.apache.spark.sql.kafka010.KafkaSourceProvider"
      )

      println("Kafka Client: AVAILABLE")

      println("Spark Kafka Connector: AVAILABLE")

      // 7. Hadoop dependency verification

      println("\n4. HADOOP DEPENDENCY TEST")

      println(
        s"Hadoop client version: ${
          org.apache.hadoop.util.VersionInfo.getVersion
        }"
      )

      Class.forName(
        "org.apache.hadoop.hdfs.DistributedFileSystem"
      )

      println("HDFS Client: AVAILABLE")

      println("\n====================================")
      println("ALL ENVIRONMENT TESTS PASSED")
      println("====================================")

    } finally {

      spark.stop()
    }
  }
}