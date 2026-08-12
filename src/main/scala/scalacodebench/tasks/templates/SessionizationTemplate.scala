package scalacodebench.tasks.templates

import org.apache.spark.sql.DataFrame
import scalacodebench.generator.{DataPhenomena, DataSpecification, FieldSpec}
import scalacodebench.tasks._

/**
 * Template: User Sessionization Analytics
 *
 * Lớp bài toán: Phân nhóm các hành vi của người dùng (clickstream, transactions)
 * thành các session hoạt động dựa trên khoảng thời gian ngắt (inactivity timeout).
 */
case class SessionizationTemplate(
  defaultDataSpec: DataSpecification = DataSpecification(
    name = "user_sessionization",
    description = "Clickstream event data with user_id and event_time for sessionization",
    fields = List(
      FieldSpec.uuid("event_id"),
      FieldSpec.nullable("user_id", nullRate = 0.02),
      FieldSpec.eventTime("event_time", lateEventRate = 0.05),
      FieldSpec.enum("action", List("VIEW", "SEARCH", "ADD_TO_CART", "PURCHASE")),
      FieldSpec.bounded("duration_sec", 1.0, 300.0)
    ),
    phenomena = DataPhenomena(
      skewFactor = 0.40,
      lateEventRate = 0.05,
      nullRate = 0.02
    ),
    rowCount = 50000,
    randomSeed = 998877L
  )
) extends LogicTemplate {

  val id: String           = "user_sessionization"
  val name: String         = "User Sessionization Analytics"
  val description: String  = "Group user clickstream events into sessions with inactivity timeout threshold"
  val templateType: TemplateType = BatchTemplate
  val difficulty: Difficulty     = Hard

  val requiredSkills: List[String] = List(
    "Window.partitionBy",
    "lag() function",
    "coalesce & unix_timestamp",
    "sum() over cumulative window for session_id"
  )

  val taskDescription: String =
    s"""Given a user event DataFrame with columns: user_id, event_time, action, duration_sec.
       |Group events for each user into sessions. A new session starts whenever the gap between
       |consecutive events for the same user exceeds 1800 seconds (30 minutes).
       |
       |Requirements:
       |  - Exclude records where user_id is null
       |  - Calculate session_id per user (starting from 1 for each user)
       |  - Compute session start time, session end time, total events, and total duration per session
       |  - Output schema: (user_id, session_id, session_start, session_end, total_events, total_duration)
       |  - Sort result by (user_id, session_id)
       |""".stripMargin

  override val technicalConstraints: List[String] = List(
    "Must filter out null user_id records",
    "Must correctly handle gap boundary (gap > 1800s creates new session)",
    "Output must be deterministically sorted by user_id ASC, session_id ASC"
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import org.apache.spark.sql.expressions.Window
    import org.apache.spark.sql.functions._

    val cleanedDF = df.filter(col("user_id").isNotNull)

    val userWindow = Window.partitionBy("user_id").orderBy("event_time")

    // Calculate gap in seconds from previous event
    val prevTimeDF = cleanedDF.withColumn(
      "prev_time",
      lag("event_time", 1).over(userWindow)
    )

    val isNewSessionDF = prevTimeDF.withColumn(
      "is_new_session",
      when(col("prev_time").isNull, 1)
        .when(unix_timestamp(col("event_time")) - unix_timestamp(col("prev_time")) > 1800, 1)
        .otherwise(0)
    )

    val sessionIDDF = isNewSessionDF.withColumn(
      "session_id",
      sum("is_new_session").over(userWindow)
    )

    sessionIDDF
      .groupBy("user_id", "session_id")
      .agg(
        min("event_time").as("session_start"),
        max("event_time").as("session_end"),
        count("*").as("total_events"),
        sum("duration_sec").cast("double").as("total_duration")
      )
      .orderBy("user_id", "session_id")
  }
}
