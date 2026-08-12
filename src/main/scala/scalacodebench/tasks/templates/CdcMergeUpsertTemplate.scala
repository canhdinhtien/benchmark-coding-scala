package scalacodebench.tasks.templates

import org.apache.spark.sql.DataFrame
import scalacodebench.generator.{DataPhenomena, DataSpecification, FieldSpec}
import scalacodebench.tasks._

/**
 * Template: CDC (Change Data Capture) Merge Upsert
 *
 * Lớp bài toán: Xử lý luồng dữ liệu thay đổi (INSERT / UPDATE / DELETE)
 * bằng cách áp dụng logic Merge / Upsert chuẩn xác theo khoá chính và timestamp.
 */
case class CdcMergeUpsertTemplate(
  defaultDataSpec: DataSpecification = DataSpecification(
    name = "cdc_merge_upsert",
    description = "Change Data Capture events with transaction_id, status, and event_time",
    fields = List(
      FieldSpec.uuid("transaction_id"),
      FieldSpec.eventTime("event_time", lateEventRate = 0.15),
      FieldSpec.enum("op_type", List("INSERT", "UPDATE", "DELETE")),
      FieldSpec.bounded("amount", 10.0, 10000.0),
      FieldSpec.enum("status", List("PENDING", "COMPLETED", "CANCELLED"))
    ),
    phenomena = DataPhenomena(
      skewFactor = 0.30,
      lateEventRate = 0.15,
      nullRate = 0.01
    ),
    rowCount = 50000,
    randomSeed = 445566L
  )
) extends LogicTemplate {

  val id: String           = "cdc_merge_upsert"
  val name: String         = "CDC Merge Upsert Deduplication"
  val description: String  = "Apply CDC changes keeping latest operation state per entity key"
  val templateType: TemplateType = BatchTemplate
  val difficulty: Difficulty     = Medium

  val requiredSkills: List[String] = List(
    "Window.partitionBy",
    "row_number()",
    "CDC state handling",
    "filter DELETE ops"
  )

  val taskDescription: String =
    s"""Given a CDC stream DataFrame containing transaction_id, event_time, op_type, amount, status.
       |Multiple operations may exist for the same transaction_id.
       |
       |Requirements:
       |  - For each transaction_id, determine the final state based on the record with the latest event_time.
       |  - If the latest operation (op_type) is 'DELETE', the transaction must be excluded from the final output.
       |  - Output schema: (transaction_id, op_type, amount, status, event_time)
       |  - Sort result by transaction_id ASC
       |""".stripMargin

  override val technicalConstraints: List[String] = List(
    "Must use event_time to rank latest record per transaction_id",
    "Records whose final op_type is 'DELETE' must be filtered out",
    "Output must contain unique transaction_id records"
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import org.apache.spark.sql.expressions.Window
    import org.apache.spark.sql.functions._

    val windowSpec = Window
      .partitionBy("transaction_id")
      .orderBy(col("event_time").desc_nulls_last)

    df.withColumn("_rn", row_number().over(windowSpec))
      .filter(col("_rn") === 1)
      .drop("_rn")
      .filter(col("op_type") =!= "DELETE")
      .orderBy("transaction_id")
  }
}
