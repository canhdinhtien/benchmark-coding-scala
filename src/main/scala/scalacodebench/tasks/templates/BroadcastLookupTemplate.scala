package scalacodebench.tasks.templates

import org.apache.spark.sql.DataFrame
import scalacodebench.generator.{DataPhenomena, DataSpecification, FieldSpec}
import scalacodebench.tasks._

/**
 * Template: Broadcast Join with Dimension Metadata
 *
 * Lớp bài toán: Thực hiện Broadcast Join tối ưu hóa cho bảng dữ liệu lớn
 * (Fact table) với bảng danh mục phân loại nhỏ (Dimension table).
 */
case class BroadcastLookupTemplate(
  defaultDataSpec: DataSpecification = DataSpecification(
    name = "broadcast_lookup",
    description = "Sensor events joined with high-cardinality metadata lookup",
    fields = List(
      FieldSpec.uuid("event_id"),
      FieldSpec.enum("status", List("NORMAL", "WARNING", "CRITICAL")),
      FieldSpec.bounded("amount", 0.0, 1000.0),
      FieldSpec.skewed("country", Map(
        "US" -> 60.0,
        "IN" -> 20.0,
        "VN" -> 10.0,
        "JP" -> 10.0
      )),
      FieldSpec.eventTime("event_time", lateEventRate = 0.0)
    ),
    phenomena = DataPhenomena(
      skewFactor = 0.60,
      lateEventRate = 0.0,
      nullRate = 0.0
    ),
    rowCount = 50000,
    randomSeed = 778899L
  )
) extends LogicTemplate {

  val id: String           = "broadcast_lookup"
  val name: String         = "Broadcast Join Dimension Enrichment"
  val description: String  = "Enrich fact events using broadcast join on small metadata dimension"
  val templateType: TemplateType = BatchTemplate
  val difficulty: Difficulty     = Medium

  val requiredSkills: List[String] = List(
    "broadcast() join hint",
    "left outer join",
    "coalesce default values",
    "aggregation after join"
  )

  val taskDescription: String =
    s"""Given a fact DataFrame containing event_id, status, amount, country, event_time.
       |Enrich each row by joining with a small metadata lookup table mapping country code to full region name.
       |
       |Lookup data mapping:
       |  - US -> Americas
       |  - IN -> Asia Pacific
       |  - VN -> Southeast Asia
       |  - JP -> East Asia
       |  (Default for unknown: Unknown Region)
       |
       |Requirements:
       |  - Perform a broadcast left join on country
       |  - Compute total amount and event count per region_name
       |  - Output schema: (region_name, total_amount, event_count)
       |  - Sort result by total_amount DESC
       |""".stripMargin

  override val technicalConstraints: List[String] = List(
    "Must use broadcast join hint for dimension table",
    "Handle unknown/unmatched country codes with 'Unknown Region'",
    "Output must be sorted by total_amount DESC"
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import org.apache.spark.sql.functions._

    val spark = df.sparkSession
    import spark.implicits._

    val dimensionDF = spark.createDataFrame(Seq(
      ("US", "Americas"),
      ("IN", "Asia Pacific"),
      ("VN", "Southeast Asia"),
      ("JP", "East Asia")
    )).toDF("country", "region_name")

    df.join(broadcast(dimensionDF), Seq("country"), "left")
      .withColumn("region_name", coalesce(col("region_name"), lit("Unknown Region")))
      .groupBy("region_name")
      .agg(
        sum("amount").cast("double").as("total_amount"),
        count("*").as("event_count")
      )
      .orderBy(col("total_amount").desc_nulls_last)
  }
}
