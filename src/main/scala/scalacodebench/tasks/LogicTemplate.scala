package scalacodebench.tasks

import org.apache.spark.sql.DataFrame
import scalacodebench.generator.{DataPhenomena, DataSpecification, SkewedStringFieldSpec}

/**
 * Mô tả trừu tượng cho một lớp bài toán Big Data Engineering.
 *
 * LogicTemplate là đơn vị cơ bản để xây dựng benchmark items.
 * Mỗi template đại diện cho một '''lớp bài toán''' phổ biến trong hệ thống Big Data,
 * hoàn toàn độc lập với miền nghiệp vụ cụ thể.
 *
 * Ví dụ, template [[StatefulAggregationTemplate]] mô tả lớp bài toán
 * "tính tổng/đếm theo key qua thời gian" - có thể được diễn giải thành:
 *  - Thống kê doanh thu theo quốc gia trong thương mại điện tử
 *  - Đếm số click theo campaign trong hệ thống quảng cáo
 *  - Tính nhiệt độ trung bình theo vùng trong IoT
 *
 * '''Quy trình xây dựng benchmark từ template:'''
 * {{{
 *   LogicTemplate  →  Scenario Mutation  →  Problem Statement
 *        ↓
 *   DataSpecification  →  DatasetBuilder  →  Input DataFrame
 *        ↓
 *   ReferencePipeline  →  Ground Truth DataFrame
 *        ↓
 *   Benchmark Item (Problem + Input + GroundTruth)
 * }}}
 *
 * @see [[ReferencePipeline]] để biết cách hiện thực pipeline tham chiếu
 * @see [[scalacodebench.generator.DataSpecification]] để biết cách mô tả dữ liệu
 */
trait LogicTemplate {

  /**
   * Tên định danh duy nhất của template.
   * Dùng để đặt tên file và log.
   */
  def id: String

  /**
   * Tên hiển thị của template.
   */
  def name: String

  /**
   * Mô tả lớp bài toán mà template này đại diện.
   */
  def description: String

  /**
   * Loại template (Batch hoặc Streaming).
   */
  def templateType: TemplateType

  /**
   * Mức độ khó của bài toán.
   */
  def difficulty: Difficulty

  /**
   * Các kỹ năng Spark/Scala cần thiết để giải bài toán này.
   */
  def requiredSkills: List[String]

  /**
   * DataSpecification mặc định cho template này.
   * Người dùng có thể override bằng spec của riêng mình.
   */
  def defaultDataSpec: DataSpecification

  /**
   * Hàm tham chiếu (Reference Pipeline) cho template này.
   * Nhận DataFrame đầu vào và trả về kết quả chuẩn.
   */
  def referenceLogic: DataFrame => DataFrame

  /**
   * Mô tả bài toán theo dạng text để đưa vào prompt.
   * Phần này là phần '''context-neutral''' - không đề cập đến miền nghiệp vụ cụ thể.
   */
  def taskDescription: String

  /**
   * Các ràng buộc kỹ thuật mà lời giải phải thỏa mãn (cho Track B).
   * Ví dụ: "Không dùng cartesian join", "Xử lý được data skew".
   */
  def technicalConstraints: List[String] = List.empty

  /**
   * Danh sách các kịch bản robustness test cho template này.
   */
  def robustnessScenarios: List[RobustnessScenario] = List.empty
}

// ─────────────────────────────────────────────────────────────────────────────
// Sealed type hierarchies
// ─────────────────────────────────────────────────────────────────────────────

/** Loại template: xử lý batch hay streaming. */
sealed trait TemplateType
case object BatchTemplate extends TemplateType
case object StreamingTemplate extends TemplateType

/** Mức độ khó của bài toán. */
sealed trait Difficulty
case object Easy extends Difficulty       // Track A: functional correctness
case object Medium extends Difficulty     // Track A + B basics
case object Hard extends Difficulty       // Track B: optimization required
case object Expert extends Difficulty     // Track B: advanced distributed patterns

/** Một kịch bản kiểm tra robustness với dữ liệu bất lợi. */
case class RobustnessScenario(
  name: String,
  description: String,
  dataModifier: DataSpecification => DataSpecification
)

// ─────────────────────────────────────────────────────────────────────────────
// Concrete LogicTemplate implementations
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Template: Stateful Aggregation
 *
 * Lớp bài toán: tính toán thống kê (sum, count, avg...) nhóm theo key.
 * Đây là template cơ bản nhất, xuất hiện trong hầu hết các hệ thống dữ liệu.
 *
 * '''Thách thức chính:''' Data Skew - khi một số key chiếm phần lớn dữ liệu,
 * các task tương ứng sẽ chạy lâu hơn nhiều so với phần còn lại.
 *
 * '''Kỹ năng cần thiết:'''
 *  - groupBy + agg (sum, count, avg)
 *  - Xử lý null trong aggregation
 *  - Data salting để xử lý skew (Track B)
 */
case class StatefulAggregationTemplate(
  defaultDataSpec: DataSpecification = DataSpecification.ecommerceTransactions()
) extends LogicTemplate {

  val id          = "stateful_aggregation"
  val name        = "Stateful Aggregation"
  val description = "Group-by aggregation with skewed key distribution"
  val templateType = BatchTemplate
  val difficulty   = Medium

  val requiredSkills = List(
    "groupBy", "agg", "sum", "count", "avg",
    "null handling in aggregation",
    "data skew mitigation (salting / repartition)"
  )

  val taskDescription: String =
    s"""Given a DataFrame with schema: ${defaultDataSpec.fieldNames.mkString(", ")},
       |compute the following aggregations grouped by the key column:
       |  - Total amount (sum of 'amount' column)
       |  - Event count (number of records)
       |  - Average amount
       |
       |Requirements:
       |  - Handle null values in 'amount' (exclude from sum/avg)
       |  - Output schema: (key_column, total_amount: Double, event_count: Long, avg_amount: Double)
       |  - The input data may have significant key skew
       |""".stripMargin

  override val technicalConstraints = List(
    "Must handle null values in numeric columns",
    "Output must be sorted by total_amount DESC for determinism",
    "Solution should be efficient with skewed key distributions"
  )

  override val robustnessScenarios = List(
    RobustnessScenario(
      name = "extreme_skew",
      description = "99% of data on a single key",
      dataModifier = spec => spec.copy(
        phenomena = spec.phenomena.copy(skewFactor = 0.99),
        fields = spec.fields.map {
          case s: SkewedStringFieldSpec => s.copy(
            distribution = Map("US" -> 99.0, "OTHER" -> 1.0)
          )
          case other => other
        }
      )
    ),
    RobustnessScenario(
      name = "null_explosion",
      description = "50% of amount values are null",
      dataModifier = spec => spec.copy(
        phenomena = spec.phenomena.copy(nullRate = 0.5)
      )
    )
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import df.sparkSession.implicits._
    import org.apache.spark.sql.functions._

    // Tìm key column (SkewedStringFieldSpec hoặc EnumFieldSpec)
    val keyCol    = "country"
    val valueCol  = "amount"

    df.groupBy(col(keyCol))
      .agg(
        sum(col(valueCol)).cast("double").as("total_amount"),
        count("*").as("event_count"),
        avg(col(valueCol)).as("avg_amount")
      )
      .orderBy(col("total_amount").desc_nulls_last)
  }
}

/**
 * Template: Sliding Window Analytics
 *
 * Lớp bài toán: tính toán thống kê trong cửa sổ thời gian trượt.
 *
 * '''Thách thức chính:''' Late Events - các sự kiện đến sau khi cửa sổ đã đóng
 * làm cho kết quả tính toán cần được cập nhật hoặc bị bỏ qua.
 *
 * '''Kỹ năng cần thiết:'''
 *  - window() function
 *  - Watermarking cho late events
 *  - Event time vs processing time
 */
case class SlidingWindowTemplate(
  defaultDataSpec: DataSpecification = DataSpecification.ecommerceTransactions()
) extends LogicTemplate {

  val id           = "sliding_window"
  val name         = "Sliding Window Analytics"
  val description  = "Time-window aggregation with late event handling"
  val templateType = BatchTemplate
  val difficulty   = Hard

  val requiredSkills = List(
    "window() function",
    "event_time aggregation",
    "handling late events",
    "watermark concepts"
  )

  val taskDescription: String =
    s"""Given a DataFrame with an event_time (TimestampType) column,
       |compute aggregations using a 1-hour tumbling window grouped by a key column.
       |
       |Requirements:
       |  - Use event_time as the time dimension (NOT processing time)
       |  - Window size: 1 hour
       |  - Group by: window + key column
       |  - Aggregations: count and sum of amount
       |  - Exclude late events that fall outside the window bounds
       |  - Output schema: (window_start, window_end, key, event_count, total_amount)
       |""".stripMargin

  override val technicalConstraints = List(
    "Must use event_time column, not current_timestamp()",
    "Windows must be non-overlapping (tumbling)",
    "Must handle late events gracefully (exclude or flag)"
  )

  override val robustnessScenarios = List(
    RobustnessScenario(
      name = "all_late_events",
      description = "All events are late (stress test for late event handling)",
      dataModifier = spec => spec.copy(
        phenomena = spec.phenomena.copy(lateEventRate = 1.0)
      )
    ),
    RobustnessScenario(
      name = "high_late_rate",
      description = "50% late events",
      dataModifier = spec => spec.copy(
        phenomena = spec.phenomena.copy(lateEventRate = 0.5)
      )
    )
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import org.apache.spark.sql.functions._

    df.groupBy(
        window(col("event_time"), "1 hour"),
        col("country")
      )
      .agg(
        count("*").as("event_count"),
        sum(col("amount")).cast("double").as("total_amount")
      )
      .select(
        col("window.start").as("window_start"),
        col("window.end").as("window_end"),
        col("country"),
        col("event_count"),
        col("total_amount")
      )
      .orderBy("window_start", "country")
  }
}

/**
 * Template: Skewed Join Processing
 *
 * Lớp bài toán: thực hiện JOIN giữa hai bảng khi một bảng có Data Skew.
 *
 * '''Thách thức chính:''' Shuffle Join khi một key chiếm phần lớn dữ liệu
 * sẽ gây ra Shuffle không đồng đều và làm một số executor chậm hơn nhiều.
 *
 * '''Kỹ năng cần thiết:'''
 *  - join() với các loại join
 *  - Broadcast Join khi một bên nhỏ
 *  - Data Salting cho skewed join
 *  - Adaptive Query Execution hints
 */
case class SkewedJoinTemplate(
  defaultDataSpec: DataSpecification = DataSpecification.ecommerceTransactions()
) extends LogicTemplate {

  val id           = "skewed_join"
  val name         = "Skewed Join Processing"
  val description  = "Join operation on datasets with skewed key distribution"
  val templateType = BatchTemplate
  val difficulty   = Hard

  val requiredSkills = List(
    "join()", "broadcast join", "data salting",
    "shuffle optimization", "AQE hints"
  )

  val taskDescription: String =
    s"""Given two DataFrames:
       |  - transactions: large table with skewed country distribution
       |  - country_info: small lookup table with country metadata
       |
       |Perform an inner join on 'country' key and aggregate results.
       |
       |Requirements:
       |  - Join transactions with country_info on 'country'
       |  - Compute total_amount and event_count per country (with country_name from lookup)
       |  - Handle null join keys gracefully (exclude from result)
       |  - Output: (country, country_name, total_amount, event_count)
       |  - The join must be efficient with skewed key distribution
       |""".stripMargin

  override val technicalConstraints = List(
    "Prefer broadcast join when the small table fits in memory",
    "Must not produce duplicate rows from the join",
    "Handle null join keys (exclude from result)",
    "Solution should scale when skew factor increases"
  )

  override val robustnessScenarios = List(
    RobustnessScenario(
      name = "extreme_skew_join",
      description = "95% of records have the same join key",
      dataModifier = spec => spec.copy(
        phenomena = spec.phenomena.copy(skewFactor = 0.95)
      )
    )
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import org.apache.spark.sql.functions._

    // Tạo lookup table nhỏ (broadcasted)
    val spark = df.sparkSession
    import spark.implicits._

    val countryLookup = spark.createDataFrame(Seq(
      ("US", "United States"),
      ("IN", "India"),
      ("UK", "United Kingdom"),
      ("VN", "Vietnam"),
      ("JP", "Japan"),
      ("FR", "France"),
      ("OTHER", "Other")
    )).toDF("country", "country_name")

    df.join(broadcast(countryLookup), Seq("country"), "inner")
      .groupBy("country", "country_name")
      .agg(
        sum("amount").cast("double").as("total_amount"),
        count("*").as("event_count")
      )
      .orderBy(col("total_amount").desc_nulls_last)
  }
}

/**
 * Template: Incremental Upsert (SCD Type 1)
 *
 * Lớp bài toán: cập nhật bảng trạng thái với dữ liệu mới đến (upsert).
 * Các bản ghi mới được INSERT, bản ghi đã tồn tại được UPDATE.
 *
 * '''Thách thức chính:''' Xử lý duplicate keys, merge logic đúng đắn,
 * đảm bảo idempotency.
 *
 * '''Kỹ năng cần thiết:'''
 *  - dropDuplicates()
 *  - join + coalesce (merge pattern)
 *  - Window function (row_number để lấy bản ghi mới nhất)
 */
case class IncrementalUpsertTemplate(
  defaultDataSpec: DataSpecification = DataSpecification.ecommerceTransactions()
) extends LogicTemplate {

  val id           = "incremental_upsert"
  val name         = "Incremental Upsert (SCD Type 1)"
  val description  = "Upsert incoming records into an existing state table"
  val templateType = BatchTemplate
  val difficulty   = Medium

  val requiredSkills = List(
    "dropDuplicates", "window functions", "row_number",
    "join with merge logic", "idempotent writes"
  )

  val taskDescription: String =
    s"""Given a DataFrame of incoming transaction updates,
       |deduplicate the records by keeping the latest record per transaction_id.
       |
       |Requirements:
       |  - For each transaction_id, keep only the record with the latest event_time
       |  - If event_time is null, keep the record but rank it lowest
       |  - Output schema must match the input schema
       |  - Result must have exactly one row per transaction_id
       |""".stripMargin

  override val technicalConstraints = List(
    "Must produce exactly one row per transaction_id",
    "Must use event_time to determine 'latest' record",
    "Handle null event_time values (treat as oldest)"
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import org.apache.spark.sql.functions._
    import org.apache.spark.sql.expressions.Window

    val windowSpec = Window
      .partitionBy("transaction_id")
      .orderBy(col("event_time").desc_nulls_last)

    df.withColumn("_rank", row_number().over(windowSpec))
      .filter(col("_rank") === 1)
      .drop("_rank")
  }
}

/**
 * Template: Slowly Changing Dimensions (SCD Type 2)
 *
 * Lớp bài toán: xây dựng bảng lịch sử thay đổi theo thời gian (SCD Type 2).
 *
 * '''Thách thức chính:''' Xử lý lịch sử, đánh dấu bản ghi hiện tại vs cũ,
 * đảm bảo tính nhất quán thời gian.
 *
 * '''Kỹ năng cần thiết:'''
 *  - Window functions (lag, lead)
 *  - Complex join conditions
 *  - Date/time manipulation
 */
case class SlowlyChangingDimensionsTemplate(
  defaultDataSpec: DataSpecification = DataSpecification.ecommerceTransactions()
) extends LogicTemplate {

  val id           = "slowly_changing_dimensions"
  val name         = "Slowly Changing Dimensions Type 2"
  val description  = "Build historical change tracking with effective date ranges"
  val templateType = BatchTemplate
  val difficulty   = Expert

  val requiredSkills = List(
    "window functions (lag/lead)",
    "complex join conditions",
    "date arithmetic",
    "SCD Type 2 pattern"
  )

  val taskDescription: String =
    s"""Given a DataFrame of user status changes over time,
       |build a Slowly Changing Dimension Type 2 table.
       |
       |Each output row should represent one version of a record with:
       |  - The original key (transaction_id)
       |  - The status at that point in time
       |  - effective_start: when this version became active
       |  - effective_end: when this version was superseded (null = current)
       |  - is_current: boolean flag for the latest version
       |
       |Requirements:
       |  - Order changes by event_time
       |  - Handle duplicate events at the same timestamp (keep any one)
       |  - Output must be ordered by (transaction_id, effective_start)
       |""".stripMargin

  override val technicalConstraints = List(
    "is_current must be true for exactly one row per transaction_id",
    "effective_end of current row must be null",
    "effective_end of non-current rows must equal effective_start of next version"
  )

  val referenceLogic: DataFrame => DataFrame = { df =>
    import org.apache.spark.sql.functions._
    import org.apache.spark.sql.expressions.Window

    val windowSpec = Window
      .partitionBy("transaction_id")
      .orderBy("event_time")

    df.withColumn("effective_start", col("event_time"))
      .withColumn(
        "effective_end",
        lead(col("event_time"), 1).over(windowSpec)
      )
      .withColumn(
        "is_current",
        col("effective_end").isNull
      )
      .select(
        col("transaction_id"),
        col("status"),
        col("effective_start"),
        col("effective_end"),
        col("is_current")
      )
      .orderBy("transaction_id", "effective_start")
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Registry
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Registry chứa tất cả các LogicTemplate hiện có.
 *
 * Dùng để lookup template theo ID và liệt kê tất cả template.
 */
object LogicTemplateRegistry {

  /** Tất cả templates được đăng ký trong hệ thống. */
  val all: List[LogicTemplate] = List(
    StatefulAggregationTemplate(),
    SlidingWindowTemplate(),
    SkewedJoinTemplate(),
    IncrementalUpsertTemplate(),
    SlowlyChangingDimensionsTemplate(),
    scalacodebench.tasks.templates.SessionizationTemplate(),
    scalacodebench.tasks.templates.CdcMergeUpsertTemplate(),
    scalacodebench.tasks.templates.NestedJsonExplodeTemplate(),
    scalacodebench.tasks.templates.BroadcastLookupTemplate()
  )

  /** Map từ template ID -> LogicTemplate để tra cứu nhanh. */
  val byId: Map[String, LogicTemplate] =
    all.map(t => t.id -> t).toMap

  /**
   * Tìm template theo ID.
   *
   * @param id Template ID
   * @return Some(template) nếu tìm thấy, None nếu không
   */
  def find(id: String): Option[LogicTemplate] = byId.get(id)

  /**
   * Lọc templates theo mức độ khó.
   */
  def byDifficulty(difficulty: Difficulty): List[LogicTemplate] =
    all.filter(_.difficulty == difficulty)

  /**
   * Lọc templates theo loại (Batch/Streaming).
   */
  def byType(templateType: TemplateType): List[LogicTemplate] =
    all.filter(_.templateType == templateType)

  /**
   * In danh sách tất cả templates ra console.
   */
  def printAll(): Unit = {
    println("=" * 70)
    println("REGISTERED LOGIC TEMPLATES")
    println("=" * 70)
    all.foreach { t =>
      println(f"  [${t.id}%-35s] ${t.name} (${t.difficulty})")
    }
    println(s"\nTotal: ${all.size} templates")
    println("=" * 70)
  }
}

// Import cho SkewedStringFieldSpec dùng trong robustnessScenarios
import scalacodebench.generator.SkewedStringFieldSpec
