package ids

import ids.common.FeatureSchema

object FeatureSchemaTest {

  def main(args: Array[String]): Unit = {

    FeatureSchema.printSummary()

    require(
      FeatureSchema.getFeatures().length == 76
    )

    require(
      FeatureSchema.getFeatures(true).length == 79
    )

    println("ALL FEATURE SCHEMA TESTS PASSED")
  }
}