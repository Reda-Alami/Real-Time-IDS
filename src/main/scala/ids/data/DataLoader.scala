package ids.data

import ids.config.ProjectConfig

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

import java.nio.file.{Files, Paths}

object DataLoader {

  val EXPECTED_FILES = 8

  val RAW_COLUMN_COUNT = 85

  val UNIQUE_COLUMN_COUNT = 84

  // Normalize source column names

  def normalizeColumnName(name: String): String = {

    name
      .trim
      .toLowerCase(java.util.Locale.ROOT)
      .replace("/s", "_per_second")
      .replaceAll("[^a-z0-9]+", "_")
      .stripPrefix("_")
      .stripSuffix("_")
  }

  // Assign unique names to duplicated columns

  def uniqueColumnNames(
                         columns: Array[String]
                       ): Array[String] = {

    val counts =
      scala.collection.mutable.Map.empty[String, Int]

    columns.map { originalName =>

      val normalized =
        normalizeColumnName(originalName)

      val count =
        counts.getOrElse(normalized, 0) + 1

      counts.update(normalized, count)

      if (count == 1)
        normalized
      else
        s"${normalized}_duplicate_$count"
    }
  }

  // Discover source CSV files

  def discoverFiles(
                     rawPath: String
                   ): Seq[String] = {

    val directory = Paths.get(rawPath)

    require(
      Files.isDirectory(directory),
      s"Dataset directory not found: $rawPath"
    )

    val stream = Files.list(directory)

    try {

      import scala.collection.JavaConverters._

      val files = stream.iterator()
        .asScala
        .filter(path => Files.isRegularFile(path))
        .filter(
          _.getFileName.toString.toLowerCase.endsWith(".csv")
        )
        .map(_.toAbsolutePath.toString)
        .toSeq
        .sorted

      require(
        files.size == EXPECTED_FILES,
        s"Expected $EXPECTED_FILES CSV files, found ${files.size}"
      )

      files

    } finally {

      stream.close()
    }
  }

  // Load a single CSV file

  def loadFile(
                spark: SparkSession,
                filePath: String
              ): DataFrame = {

    val rawDF = spark.read

      .option("header", "true")

      .option("inferSchema", "false")

      .option("encoding", "ISO-8859-1")

      .option("mode", "FAILFAST")

      .csv(filePath)

    require(
      rawDF.columns.length == RAW_COLUMN_COUNT,
      s"Unexpected column count in $filePath"
    )

    // Rename columns by their original positions.
    // Spark may automatically rename duplicated CSV headers.

    val originalNames = rawDF.columns.clone()

    originalNames(40) = "Fwd Header Length"

    originalNames(61) = "Fwd Header Length"

    val normalizedNames =
      uniqueColumnNames(originalNames)

    val normalizedDF =
      rawDF.toDF(normalizedNames: _*)

    require(
      normalizedDF.columns.contains(
        "fwd_header_length_duplicate_2"
      ),
      "Expected duplicated feature not found"
    )

    val result = normalizedDF

      .drop("fwd_header_length_duplicate_2")

      .withColumnRenamed(
        "timestamp",
        "timestamp_raw"
      )

    require(
      result.columns.length == UNIQUE_COLUMN_COUNT
    )

    result.withColumn(
      "source_file",
      lit(Paths.get(filePath).getFileName.toString)
    )
  }

  // Load and combine all source files

  def load(
            spark: SparkSession,

            rawPath: String = ProjectConfig.RAW_DATA_PATH

          ): DataFrame = {

    val files = discoverFiles(rawPath)

    println("\n====================================")
    println("CICIDS2017 DATA LOADER")
    println("====================================")

    println(s"Dataset directory: $rawPath")

    println(s"CSV files: ${files.size}")

    val dataFrames = files.map { file =>

      println(
        s"Loading: ${Paths.get(file).getFileName}"
      )

      loadFile(spark, file)
    }

    val referenceColumns =
      dataFrames.head.columns.toSeq

    dataFrames.foreach { df =>

      require(
        df.columns.toSeq == referenceColumns,
        "Inconsistent normalized CSV schema"
      )
    }

    val combinedDF = dataFrames.reduce {
      (left, right) => left.unionByName(right)
    }

    println(
      s"Combined columns: ${combinedDF.columns.length}"
    )

    combinedDF
  }
}