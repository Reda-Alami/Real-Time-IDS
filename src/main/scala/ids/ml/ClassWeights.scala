package ids.ml

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object ClassWeights {

  case class Weights(
                      benign: Double,
                      attack: Double
                    )

  def compute(trainingDF: DataFrame): Weights = {

    val counts = trainingDF
      .groupBy("binary_label")
      .count()
      .collect()
      .map { row =>
        row.getAs[Double]("binary_label") ->
          row.getAs[Long]("count")
      }
      .toMap

    require(
      counts.keySet == Set(0.0, 1.0),
      "Training data must contain both binary classes."
    )

    val benignCount = counts(0.0)
    val attackCount = counts(1.0)

    val total = benignCount + attackCount

    val benignWeight =
      total.toDouble / (2.0 * benignCount)

    val attackWeight =
      total.toDouble / (2.0 * attackCount)

    println("====================================")
    println("CLASS WEIGHT COMPUTATION")
    println("====================================")

    println(s"Total training records: $total")
    println(s"BENIGN records: $benignCount")
    println(s"ATTACK records: $attackCount")

    println(f"BENIGN weight: $benignWeight%.6f")
    println(f"ATTACK weight: $attackWeight%.6f")

    println(
      f"Weight ratio: ${attackWeight / benignWeight}%.4f"
    )

    Weights(
      benign = benignWeight,
      attack = attackWeight
    )
  }

  def applyWeights(
                    df: DataFrame,
                    weights: Weights
                  ): DataFrame = {

    df.withColumn(
      "class_weight",
      when(
        col("binary_label") === 0.0,
        lit(weights.benign)
      ).when(
        col("binary_label") === 1.0,
        lit(weights.attack)
      ).otherwise(lit(null).cast("double"))
    )
  }
}