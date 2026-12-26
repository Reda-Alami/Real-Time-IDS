package ids.data

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object ExploratoryAnalysis {

  case class EDAResults(
                         summary: DataFrame,
                         labelDistribution: DataFrame,
                         binaryDistribution: DataFrame,
                         fileDistribution: DataFrame
                       )

  private val knownAttackLabels = Seq(
    "DDOS",
    "PORTSCAN",
    "BOT",
    "INFILTRATION",
    "FTP-PATATOR",
    "SSH-PATATOR",
    "DOS HULK",
    "DOS GOLDENEYE",
    "DOS SLOWLORIS",
    "DOS SLOWHTTPTEST",
    "HEARTBLEED"
  )

  def analyze(df: DataFrame): EDAResults = {

    println("====================================")
    println("CICIDS2017 - EXPLORATORY ANALYSIS")
    println("====================================")

    // Aggregate first to limit memory consumption

    val grouped = df
      .select(
        col("source_file"),
        upper(trim(col("label"))).as("label")
      )
      .withColumn(
        "label",
        when(
          col("label").isNull ||
            length(col("label")) === 0,
          lit("UNLABELLED")
        ).otherwise(col("label"))
      )
      .groupBy("source_file", "label")
      .agg(count(lit(1)).as("records"))
      .cache()

    val totalRecords = grouped
      .agg(sum("records"))
      .first()
      .getLong(0)

    // Multiclass distribution

    val labelDistribution = grouped
      .groupBy("label")
      .agg(sum("records").as("records"))
      .withColumn(
        "percentage",
        round(
          col("records") * 100.0 / totalRecords,
          4
        )
      )
      .orderBy(desc("records"))

    // Traffic classification for exploratory analysis

    val classified = grouped.withColumn(
      "traffic_class",
      when(
        col("label") === "BENIGN",
        lit("BENIGN")
      ).when(
        col("label") === "UNLABELLED",
        lit("UNLABELLED")
      ).when(
        col("label").isin(knownAttackLabels: _*) ||
          col("label").rlike(
            "^WEB ATTACK.*(BRUTE FORCE|XSS|SQL INJECTION)$"
          ),
        lit("ATTACK")
      ).otherwise(lit("UNKNOWN"))
    )

    val binaryDistribution = classified
      .groupBy("traffic_class")
      .agg(sum("records").as("records"))
      .withColumn(
        "percentage",
        round(
          col("records") * 100.0 / totalRecords,
          4
        )
      )
      .orderBy(desc("records"))

    // Distribution by source file

    val fileDistribution = classified
      .groupBy("source_file")
      .agg(
        sum("records").as("total_records"),

        sum(
          when(
            col("traffic_class") === "BENIGN",
            col("records")
          ).otherwise(0L)
        ).as("benign_records"),

        sum(
          when(
            col("traffic_class") === "ATTACK",
            col("records")
          ).otherwise(0L)
        ).as("attack_records"),

        sum(
          when(
            col("traffic_class") === "UNLABELLED",
            col("records")
          ).otherwise(0L)
        ).as("unlabelled_records"),

        sum(
          when(
            col("traffic_class") === "UNKNOWN",
            col("records")
          ).otherwise(0L)
        ).as("unknown_records")
      )
      .orderBy("source_file")

    // Global dataset statistics

    val summary = classified.agg(
      sum("records").as("total_records"),

      countDistinct("source_file")
        .as("total_files"),

      countDistinct(
        when(
          col("traffic_class").isin("BENIGN", "ATTACK"),
          col("label")
        )
      ).as("known_classes"),

      sum(
        when(
          col("traffic_class") === "BENIGN",
          col("records")
        ).otherwise(0L)
      ).as("benign_records"),

      sum(
        when(
          col("traffic_class") === "ATTACK",
          col("records")
        ).otherwise(0L)
      ).as("attack_records"),

      sum(
        when(
          col("traffic_class") === "UNLABELLED",
          col("records")
        ).otherwise(0L)
      ).as("unlabelled_records"),

      sum(
        when(
          col("traffic_class") === "UNKNOWN",
          col("records")
        ).otherwise(0L)
      ).as("unknown_records")
    )

    println("========== GLOBAL SUMMARY ==========")
    summary.show(false)

    println("========== LABEL DISTRIBUTION ==========")
    labelDistribution.show(30, false)

    println("========== BINARY DISTRIBUTION ==========")
    binaryDistribution.show(false)

    println("========== DISTRIBUTION BY FILE ==========")
    fileDistribution.show(20, false)

    EDAResults(
      summary,
      labelDistribution,
      binaryDistribution,
      fileDistribution
    )
  }

  def export(
              results: EDAResults,
              outputPath: String = "results/eda"
            ): Unit = {

    val tables = Seq(
      "dataset_summary" -> results.summary,
      "label_distribution" -> results.labelDistribution,
      "binary_distribution" -> results.binaryDistribution,
      "file_distribution" -> results.fileDistribution
    )

    tables.foreach { case (name, data) =>

      val path = s"$outputPath/$name"

      data.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(path)

      println(s"CSV exported: $path")
    }
  }
}