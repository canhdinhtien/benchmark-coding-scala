package scalacodebench.tasks.templates

import scalacodebench.generator.{DataPhenomena, DataSpecification, FieldSpec}
import scalacodebench.tasks._

/**
 * Template Example 001: E-commerce Revenue by Country (Batch Aggregation).
 *
 * Đây là ví dụ cụ thể của [[StatefulAggregationTemplate]] với context e-commerce.
 * Dùng cho workshop, tutorial, và demo.
 */
object ExampleTemplate001 {

  val template: LogicTemplate = StatefulAggregationTemplate(
    defaultDataSpec = DataSpecification(
      name = "ecommerce_revenue_example",
      description = "E-commerce transaction data with geographic skew (US dominant)",
      fields = List(
        FieldSpec.uuid("transaction_id"),
        FieldSpec.skewed("country", Map(
          "US" -> 70.0,
          "IN" -> 12.0,
          "UK" -> 8.0,
          "VN" -> 5.0,
          "JP" -> 3.0,
          "FR" -> 2.0
        )),
        FieldSpec.bounded("amount", 1.0, 5000.0),
        FieldSpec.eventTime("event_time", lateEventRate = 0.10),
        FieldSpec.enum("status", List("COMPLETED", "PENDING", "FAILED")),
        FieldSpec.nullable("user_id", nullRate = 0.05)
      ),
      phenomena = DataPhenomena(
        skewFactor = 0.70,
        lateEventRate = 0.10,
        nullRate = 0.05
      ),
      rowCount = 50000,
      randomSeed = 12345L
    )
  )

  val scenarioDescription: String =
    """You are building an analytics pipeline for a global e-commerce platform.
      |Compute the total revenue, number of transactions, and average transaction amount
      |per country from the transactions table.""".stripMargin
}
