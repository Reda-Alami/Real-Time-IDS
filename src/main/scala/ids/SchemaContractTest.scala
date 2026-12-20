package ids

import ids.common.{
  EventSchema,
  PredictionSchema,
  FeatureSchema
}

import org.apache.spark.sql.types._

object SchemaContractTest {

  def main(args: Array[String]): Unit = {

    EventSchema.printSummary()

    PredictionSchema.printSummary()

    // Verify schema dimensions

    require(EventSchema.SCHEMA.fields.length == 86)

    require(EventSchema.REQUIRED_COLUMNS.length == 84)

    require(PredictionSchema.SCHEMA.fields.length == 18)

    require(PredictionSchema.ALERT_SCHEMA.fields.length == 20)

    require(PredictionSchema.REJECTED_SCHEMA.fields.length == 5)

    // Verify unique fields

    Seq(
      EventSchema.SCHEMA,
      PredictionSchema.SCHEMA,
      PredictionSchema.ALERT_SCHEMA,
      PredictionSchema.REJECTED_SCHEMA
    ).foreach { schema =>

      require(
        schema.fieldNames.distinct.length ==
          schema.fieldNames.length
      )
    }

    // Verify numerical feature types

    FeatureSchema.FLOW_FEATURES.foreach { name =>

      require(
        EventSchema.SCHEMA(name).dataType == DoubleType
      )
    }

    // Verify nullable features

    require(
      EventSchema.SCHEMA.fields
        .filter(_.nullable)
        .map(_.name)
        .toSet ==
        FeatureSchema.IMPUTATION_COLUMNS.toSet
    )

    // Verify absence of target leakage

    require(
      !EventSchema.SCHEMA.fieldNames.contains("label")
    )

    require(
      !EventSchema.SCHEMA.fieldNames.contains("binary_label")
    )

    // Verify prediction types

    require(
      PredictionSchema.SCHEMA("prediction")
        .dataType == DoubleType
    )

    require(
      PredictionSchema.SCHEMA("latency_ms")
        .dataType == LongType
    )

    println("\nALL SCHEMA CONTRACT TESTS PASSED")
  }
}