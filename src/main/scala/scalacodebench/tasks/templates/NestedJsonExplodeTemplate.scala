package scalacodebench.tasks.templates

import org.apache.spark.sql.DataFrame
import scalacodebench.generator.{DataPhenomena, DataSpecification, FieldSpec}
import scalacodebench.tasks._

/**
 * Template: Nested Structural Explode & Flatten
 *
 * Lớp bài toán: Xử lý dữ liệu JSON / Array phức tạp lồng nhau,
 * giải nén (explode) mảng và bóc tách các trường bên trong struct.
 */
case class NestedJsonExplodeTemplate(
  defaultDataSpec: DataSpecification = DataSpecification(
    name = "nested_json_explode",
    description = "Order event data with array of items as JSON string payload",
    fields = List(
      FieldSpec.uuid("order_id"),
      FieldSpec.eventTime("event_time", lateEventRate = 0.0),
      FieldSpec.enum("country", List("US", "IN", "VN", "UK")),
      FieldSpec.bounded("total_amount", 50.0, 5000.0),
      FieldSpec.json("items_payload", List("item_id", "category", "price", "qty"))
    ),
    phenomena = DataPhenomena(
      skewFactor = 0.20,
      lateEventRate = 0.0,
      nullRate = 0.0
    ),
    rowCount = 50000,
    randomSeed = 112233L
  )
) extends LogicTemplate {

  val id: String           = "nested_json_explode"
  val name: String         = "Nested JSON Explode & Unnesting"
  val description: String  = "Parse JSON string payload, explode items array, and aggregate item metrics"
  val templateType: TemplateType = BatchTemplate
  val difficulty: Difficulty     = Medium

  val requiredSkills: List[String] = List(
    "from_json",
    "explode() / inline()",
    "struct schema parsing",
    "groupBy category"
  )

  val taskDescription: String =
    s"""Given an order DataFrame containing order_id, country, and items_payload (JSON string containing array of items).
       |Each item object in the payload has: item_id (string), category (string), price (double), qty (int).
       |
       |Requirements:
       |  - Parse items_payload as JSON array of structs
       |  - Explode the items array into individual item rows
       |  - Compute item revenue as price * qty for each item
       |  - Aggregate total revenue and total quantity sold grouped by category
       |  - Output schema: (category, total_item_revenue, total_quantity_sold)
       |  - Sort result by total_item_revenue DESC
       |""".stripMargin

  override val technicalConstraints: List[String] = List(
    "Must parse JSON string using schema ArrayType(StructType)",
    "Must compute revenue per exploded item (price * qty)",
    "Output must be sorted by total_item_revenue DESC"
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import org.apache.spark.sql.functions._
    import org.apache.spark.sql.types._

    val itemSchema = ArrayType(
      StructType(Seq(
        StructField("item_id", StringType, nullable = true),
        StructField("category", StringType, nullable = true),
        StructField("price", DoubleType, nullable = true),
        StructField("qty", IntegerType, nullable = true)
      ))
    )

    df.withColumn("parsed_items", from_json(col("items_payload"), itemSchema))
      .withColumn("item", explode(col("parsed_items")))
      .select(
        col("item.category").as("category"),
        (col("item.price") * col("item.qty")).cast("double").as("item_revenue"),
        col("item.qty").cast("long").as("qty")
      )
      .groupBy("category")
      .agg(
        sum("item_revenue").cast("double").as("total_item_revenue"),
        sum("qty").as("total_quantity_sold")
      )
      .orderBy(col("total_item_revenue").desc_nulls_last)
  }
}
