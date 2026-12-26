package ids.data

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.feature.{
  VectorAssembler,
  ImputerModel
}

import java.security.MessageDigest
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import scala.collection.mutable.ArrayBuffer

object DatasetReproducibilityCheck {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("IDS Dataset Reproducibility")
      .master("local[2]")
      .config("spark.sql.shuffle.partitions", "32")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try {

      println("====================================")
      println("IDS - REPRODUCIBILITY CHECK")
      println("====================================")

      val partitions = Seq(

        (
          "train",
          DatasetSplitter.TrainPath,
          2042185L,
          398304L
        ),

        (
          "validation",
          DatasetSplitter.ValidationPath,
          393150L,
          77839L
        ),

        (
          "test",
          DatasetSplitter.TestPath,
          395205L,
          81502L
        )
      )

      val report = ArrayBuffer.empty[String]

      report += "property\tvalue"

      report += "dataset_version\tCICIDS2017-GraphX-v1"

      report += "split_seed\t42"

      // ====================================
      // 1. DATASET FINGERPRINTS
      // ====================================

      partitions.foreach {

        case (name, path, expectedCount, expectedAttacks) =>

          val df = spark.read.parquet(path)

          val countByClass = df
            .groupBy("binary_label")
            .count()
            .collect()
            .map { row =>

              row.getDouble(0) -> row.getLong(1)

            }
            .toMap

          require(
            countByClass.keySet == Set(0.0, 1.0)
          )

          val benign = countByClass(0.0)

          val attacks = countByClass(1.0)

          val total = benign + attacks

          require(total == expectedCount)

          require(attacks == expectedAttacks)

          val digest = MessageDigest.getInstance(
            "SHA-256"
          )

          val ordered = df
            .select("content_id")
            .orderBy("content_id")
            .toLocalIterator()

          var processed = 0L

          while (ordered.hasNext) {

            val row = ordered.next()

            require(!row.isNullAt(0))

            val contentId = row.getString(0)

            digest.update(
              (contentId + "\n")
                .getBytes(StandardCharsets.UTF_8)
            )

            processed += 1L
          }

          require(processed == total)

          val fingerprint = digest.digest()
            .map(b => f"${b & 0xff}%02x")
            .mkString

          println(s"========== $name ==========")

          println(s"Records: $total")

          println(s"BENIGN: $benign")

          println(s"ATTACK: $attacks")

          println(s"SHA-256: $fingerprint")

          report += s"$name.records\t$total"

          report += s"$name.benign\t$benign"

          report += s"$name.attack\t$attacks"

          report += s"$name.sha256\t$fingerprint"
      }

      // ====================================
      // 2. FEATURE PIPELINE VERIFICATION
      // ====================================

      val pipeline = PipelineModel.load(
        "models/feature_preprocessing"
      )

      val assembler = pipeline.stages.collectFirst {

        case stage: VectorAssembler => stage

      }.get

      val features = assembler.getInputCols

      require(features.length == 68)

      report += s"features.count\t${features.length}"

      features.zipWithIndex.foreach {

        case (name, index) =>

          report += s"feature.$index\t$name"
      }

      println(
        s"Selected features: ${features.length}"
      )

      // ====================================
      // 3. LEARNED MEDIANS
      // ====================================

      val imputer = pipeline.stages.collectFirst {

        case stage: ImputerModel => stage

      }.get

      val surrogates = imputer.surrogateDF

      val values = surrogates.first()

      surrogates.columns.sorted.foreach { name =>

        val value = values.getAs[Double](name)

        println(s"Median - $name: $value")

        report += s"median.$name\t$value"
      }

      // ====================================
      // 4. SAVE REPRODUCIBILITY REPORT
      // ====================================

      val output = Paths.get(
        "runtime/dataset_fingerprints.tsv"
      )

      Files.createDirectories(
        output.getParent
      )

      Files.write(

        output,

        (report.mkString("\n") + "\n")
          .getBytes(StandardCharsets.UTF_8)
      )

      println(s"Fingerprint report: $output")

      println("====================================")
      println("REPRODUCIBILITY CHECK: SUCCESS")
      println("====================================")

    } finally {

      spark.stop()

    }
  }
}