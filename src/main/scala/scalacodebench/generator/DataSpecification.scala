package scalacodebench.generator

/**
 * Mô tả đặc tả dữ liệu cho một bài toán benchmark theo phương pháp Property-based.
 *
 * Thay vì lưu trữ trực tiếp dữ liệu đầu vào dưới dạng file CSV/JSON cố định,
 * ScalaCodeBench lưu trữ các '''đặc tả''' mô tả cách dữ liệu được sinh ra.
 * Dữ liệu cụ thể chỉ được tạo trong giai đoạn xây dựng benchmark thông qua
 * [[DatasetBuilder]].
 *
 * Cách tiếp cận này cho phép:
 *  - Sinh ra nhiều bộ dữ liệu khác nhau từ cùng một đặc tả
 *  - Chủ động tạo ra các hiện tượng: Data Skew, Late Events, Null-heavy Data
 *  - Kiểm soát độ khó và độ đa dạng của benchmark
 *  - Tái lập 100% khi dùng cùng Random Seed
 *
 * '''Cấu trúc:'''
 * Một [[DataSpecification]] bao gồm:
 *  - Danh sách [[FieldSpec]] mô tả schema và phân phối của từng trường
 *  - [[DataPhenomena]] mô tả các hiện tượng đặc biệt cần inject
 *  - Metadata về kích thước và seed
 *
 * '''Ví dụ:'''
 * {{{
 * val spec = DataSpecification(
 *   name = "ecommerce_transactions",
 *   fields = List(
 *     FieldSpec.uuid("transaction_id"),
 *     FieldSpec.skewed("country", Map("US" -> 0.8, "IN" -> 0.1, "UK" -> 0.05, "OTHER" -> 0.05)),
 *     FieldSpec.bounded("amount", 1.0, 10000.0),
 *     FieldSpec.nullable("metadata", 0.2)
 *   ),
 *   phenomena = DataPhenomena(
 *     lateEventRate = 0.15,
 *     nullRate = 0.2,
 *     skewFactor = 0.8
 *   ),
 *   rowCount = 100000,
 *   randomSeed = 42L
 * )
 * }}}
 *
 * @param name        Tên định danh của spec (dùng để đặt tên file output)
 * @param description Mô tả ngắn về dữ liệu này đại diện cho bài toán gì
 * @param fields      Danh sách đặc tả từng trường trong schema
 * @param phenomena   Các hiện tượng Big Data cần inject vào dataset
 * @param rowCount    Số lượng bản ghi cần sinh
 * @param randomSeed  Seed cố định để đảm bảo tái lập kết quả
 *
 * @see [[DatasetBuilder]] để sinh DataFrame thực tế từ spec này
 * @see [[FieldSpec]] để biết các loại field distribution được hỗ trợ
 * @see [[DataPhenomena]] để biết các hiện tượng có thể inject
 */
case class DataSpecification(
  name: String,
  description: String,
  fields: List[FieldSpec],
  phenomena: DataPhenomena = DataPhenomena(),
  rowCount: Int = 10000,
  randomSeed: Long = 42L
) {

  /** Trả về danh sách tên các trường trong schema. */
  def fieldNames: List[String] = fields.map(_.name)

  /** Kiểm tra spec có chứa trường event_time không (dùng cho bài toán Streaming). */
  def hasEventTime: Boolean = fields.exists(_.isInstanceOf[EventTimeFieldSpec])

  /** Kiểm tra spec có Data Skew không. */
  def hasSkew: Boolean = phenomena.skewFactor > 0.5

  /** Kiểm tra spec có Late Events không. */
  def hasLateEvents: Boolean = phenomena.lateEventRate > 0.0

  /** Kiểm tra spec có Null-heavy Data không. */
  def hasNullHeavy: Boolean = phenomena.nullRate > 0.1

  /**
   * Tạo một phiên bản mới của spec với seed khác.
   * Hữu ích khi muốn sinh nhiều bộ dữ liệu từ cùng một đặc tả.
   */
  def withSeed(newSeed: Long): DataSpecification = copy(randomSeed = newSeed)

  /**
   * Tạo một phiên bản mới với rowCount khác (scale up/down).
   */
  def withRowCount(newRowCount: Int): DataSpecification = copy(rowCount = newRowCount)

  /**
   * Export spec dưới dạng mô tả text để đưa vào prompt cho LLM.
   */
  def toPromptDescription: String = {
    val sb = new StringBuilder
    sb.append(s"Dataset: $name\n")
    sb.append(s"Description: $description\n")
    sb.append(s"Row count: $rowCount\n\n")
    sb.append("Schema:\n")
    fields.foreach { f =>
      sb.append(s"  - ${f.name} (${f.dataType}): ${f.describeDistribution}\n")
    }
    sb.append("\nData Characteristics:\n")
    if (hasSkew)        sb.append(s"  - Data Skew: ${(phenomena.skewFactor * 100).toInt}% data concentrated on dominant key(s)\n")
    if (hasLateEvents)  sb.append(s"  - Late Events: ${(phenomena.lateEventRate * 100).toInt}% events arrive late (past watermark)\n")
    if (hasNullHeavy)   sb.append(s"  - Null Values: ~${(phenomena.nullRate * 100).toInt}% of optional fields are null\n")
    if (phenomena.schemaEvolution) sb.append("  - Schema Evolution: some records may have extra/missing fields\n")
    if (phenomena.outOfOrderEvents) sb.append("  - Out-of-Order Events: event sequence order is shuffled\n")
    sb.toString()
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// FieldSpec hierarchy
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Đặc tả cho một trường dữ liệu trong schema.
 *
 * Mỗi FieldSpec định nghĩa:
 *  - Tên trường
 *  - Kiểu dữ liệu Spark SQL
 *  - Phân phối / cách sinh giá trị
 *  - Khả năng nullable
 */
sealed trait FieldSpec {
  def name: String
  def dataType: String
  def nullable: Boolean
  def describeDistribution: String
}

/**
 * Trường UUID (unique identifier).
 *
 * @param name Tên trường
 */
case class UuidFieldSpec(
  name: String,
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "StringType"
  val describeDistribution = "Globally unique UUID"
}

/**
 * Trường String với phân phối uniform (random alphanumeric).
 *
 * @param name      Tên trường
 * @param minLength Độ dài tối thiểu
 * @param maxLength Độ dài tối đa
 */
case class RandomStringFieldSpec(
  name: String,
  minLength: Int = 5,
  maxLength: Int = 20,
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "StringType"
  val describeDistribution = s"Random alphanumeric string [length: $minLength - $maxLength]"
}

/**
 * Trường String với phân phối lệch (Skewed).
 *
 * Dùng để mô phỏng Data Skew, ví dụ 80% records đến từ "US".
 *
 * @param name         Tên trường
 * @param distribution Map từ giá trị -> trọng số (không cần normalize, builder sẽ normalize)
 *
 * '''Ví dụ:''' Map("US" -> 80, "IN" -> 10, "UK" -> 5, "OTHER" -> 5)
 */
case class SkewedStringFieldSpec(
  name: String,
  distribution: Map[String, Double],
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "StringType"
  def describeDistribution: String = {
    val sorted = distribution.toList.sortBy(-_._2)
    val top3 = sorted.take(3).map { case (k, w) =>
      val total = distribution.values.sum
      f"$k: ${w / total * 100}%.0f%%"
    }
    s"Skewed distribution: ${top3.mkString(", ")}${if (sorted.size > 3) ", ..." else ""}"
  }
}

/**
 * Trường Long/Integer với khoảng giá trị xác định.
 *
 * @param name Tên trường
 * @param min  Giá trị nhỏ nhất (inclusive)
 * @param max  Giá trị lớn nhất (inclusive)
 */
case class BoundedLongFieldSpec(
  name: String,
  min: Long,
  max: Long,
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "LongType"
  val describeDistribution = s"Uniform distribution [$min, $max]"
}

/**
 * Trường Double/Float với khoảng giá trị xác định.
 *
 * @param name Tên trường
 * @param min  Giá trị nhỏ nhất
 * @param max  Giá trị lớn nhất
 */
case class BoundedDoubleFieldSpec(
  name: String,
  min: Double,
  max: Double,
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "DoubleType"
  val describeDistribution = f"Uniform distribution [$min%.2f, $max%.2f]"
}

/**
 * Trường Boolean với xác suất true xác định.
 *
 * @param name         Tên trường
 * @param trueRate     Xác suất giá trị là true (0.0 - 1.0)
 */
case class BooleanFieldSpec(
  name: String,
  trueRate: Double = 0.5,
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "BooleanType"
  val describeDistribution = f"Boolean (true: ${trueRate * 100}%.0f%%)"
}

/**
 * Trường Timestamp cho event time trong Streaming.
 *
 * Hỗ trợ sinh Late Events - các sự kiện đến sau Watermark.
 *
 * @param name            Tên trường (thường là "event_time")
 * @param lateEventRate   Tỷ lệ sự kiện đến trễ (0.0 - 1.0)
 * @param minLateDelayMs  Độ trễ tối thiểu của late event (ms)
 * @param maxLateDelayMs  Độ trễ tối đa của late event (ms)
 * @param maxEarlyDelayMs Khoảng thời gian trước "now" cho các sự kiện đúng hạn (ms)
 */
case class EventTimeFieldSpec(
  name: String,
  lateEventRate: Double = 0.0,
  minLateDelayMs: Long = 600000L,    // 10 phút
  maxLateDelayMs: Long = 1800000L,   // 30 phút
  maxEarlyDelayMs: Long = 5000L,     // 5 giây
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "TimestampType"
  def describeDistribution: String =
    if (lateEventRate > 0)
      f"Event timestamp (${lateEventRate * 100}%.0f%% late by ${minLateDelayMs / 60000}–${maxLateDelayMs / 60000} min)"
    else
      "Event timestamp (near real-time)"
}

/**
 * Trường String với tỷ lệ null cao (Null-heavy Data).
 *
 * Dùng để mô phỏng các trường optional trong thực tế.
 *
 * @param name     Tên trường
 * @param nullRate Tỷ lệ giá trị null (0.0 - 1.0)
 * @param minLen   Độ dài tối thiểu khi có giá trị
 * @param maxLen   Độ dài tối đa khi có giá trị
 */
case class NullableStringFieldSpec(
  name: String,
  nullRate: Double = 0.2,
  minLen: Int = 3,
  maxLen: Int = 50,
  nullable: Boolean = true
) extends FieldSpec {
  val dataType = "StringType"
  val describeDistribution = f"Optional string (${nullRate * 100}%.0f%% null)"
}

/**
 * Trường Long với tỷ lệ null.
 */
case class NullableLongFieldSpec(
  name: String,
  nullRate: Double = 0.2,
  min: Long = 0L,
  max: Long = Long.MaxValue,
  nullable: Boolean = true
) extends FieldSpec {
  val dataType = "LongType"
  val describeDistribution = f"Optional long [$min, $max] (${nullRate * 100}%.0f%% null)"
}

/**
 * Trường Enum từ một tập giá trị cố định với phân phối uniform.
 *
 * @param name   Tên trường
 * @param values Danh sách các giá trị hợp lệ
 */
case class EnumFieldSpec(
  name: String,
  values: List[String],
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "StringType"
  val describeDistribution = s"Enum[${values.mkString(", ")}] (uniform)"
}

/**
 * Trường Integer với khoảng giá trị xác định.
 */
case class BoundedIntFieldSpec(
  name: String,
  min: Int,
  max: Int,
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "IntegerType"
  val describeDistribution = s"Uniform integer [$min, $max]"
}

/**
 * Trường Double với tỷ lệ null xác định.
 */
case class NullableDoubleFieldSpec(
  name: String,
  nullRate: Double = 0.2,
  min: Double = 0.0,
  max: Double = 1000.0,
  nullable: Boolean = true
) extends FieldSpec {
  val dataType = "DoubleType"
  val describeDistribution = f"Optional double [$min%.2f, $max%.2f] (${nullRate * 100}%.0f%% null)"
}

/**
 * Trường Date formatted yyyy-MM-dd.
 */
case class DateFieldSpec(
  name: String,
  startYear: Int = 2020,
  endYear: Int = 2025,
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "DateType"
  val describeDistribution = s"Date formatted yyyy-MM-dd [$startYear - $endYear]"
}

/**
 * Trường JSON String sinh thông tin dạng key-value JSON.
 */
case class JsonStringFieldSpec(
  name: String,
  keys: List[String] = List("device", "os", "ip", "session_id"),
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "StringType"
  val describeDistribution = s"JSON object string with keys [${keys.mkString(", ")}]"
}

/**
 * Trường Array[String] (mảng thẻ/log).
 */
case class ArrayStringFieldSpec(
  name: String,
  elementValues: List[String] = List("tag_a", "tag_b", "tag_c", "tag_d"),
  minLen: Int = 1,
  maxLen: Int = 4,
  nullable: Boolean = false
) extends FieldSpec {
  val dataType = "ArrayType(StringType)"
  val describeDistribution = s"Array[String] of length [$minLen-$maxLen] from [${elementValues.mkString(", ")}]"
}

// ─────────────────────────────────────────────────────────────────────────────
// DataPhenomena
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Mô tả các hiện tượng đặc thù của hệ thống Big Data cần inject vào dataset.
 *
 * Đây là phần cốt lõi tạo ra sự khác biệt giữa ScalaCodeBench và các benchmark thông thường.
 * Các hiện tượng này thường gây ra vấn đề hiệu năng hoặc tính đúng đắn trong thực tế.
 *
 * @param skewFactor       Mức độ tập trung dữ liệu trên một số key (0.0 - 1.0).
 *                         0.0 = phân phối đều, 1.0 = 100% vào 1 key.
 *                         Chủ yếu được kiểm soát qua [[SkewedStringFieldSpec]].
 * @param lateEventRate    Tỷ lệ sự kiện đến trễ hơn Watermark (0.0 - 1.0).
 *                         Được kiểm soát qua [[EventTimeFieldSpec]].
 * @param nullRate         Tỷ lệ giá trị null trong các trường optional (0.0 - 1.0).
 * @param schemaEvolution  Có inject các bản ghi với schema lệch không
 *                         (ví dụ: thêm/bỏ trường).
 * @param outOfOrderEvents Có sinh sự kiện không theo thứ tự thời gian không.
 *                         Khác late events: sự kiện đến đúng giờ nhưng thứ tự lộn xộn.
 */
case class DataPhenomena(
  skewFactor: Double = 0.0,
  lateEventRate: Double = 0.0,
  nullRate: Double = 0.0,
  schemaEvolution: Boolean = false,
  outOfOrderEvents: Boolean = false
)

// ─────────────────────────────────────────────────────────────────────────────
// FieldSpec companion object - convenience factory methods
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Factory methods tiện ích để tạo [[FieldSpec]] phổ biến.
 *
 * '''Ví dụ:'''
 * {{{
 * val fields = List(
 *   FieldSpec.uuid("id"),
 *   FieldSpec.skewed("country", Map("US" -> 80, "IN" -> 10, "UK" -> 10)),
 *   FieldSpec.bounded("amount", 1.0, 9999.0),
 *   FieldSpec.eventTime("event_time", lateEventRate = 0.15),
 *   FieldSpec.nullable("metadata", nullRate = 0.2),
 *   FieldSpec.enum("status", List("PENDING", "COMPLETED", "FAILED"))
 * )
 * }}}
 */
object FieldSpec {

  /** Tạo trường UUID không nullable. */
  def uuid(name: String): UuidFieldSpec =
    UuidFieldSpec(name)

  /** Tạo trường String ngẫu nhiên. */
  def randomString(name: String, minLength: Int = 5, maxLength: Int = 20): RandomStringFieldSpec =
    RandomStringFieldSpec(name, minLength, maxLength)

  /**
   * Tạo trường String với phân phối lệch.
   *
   * @param name         Tên trường
   * @param distribution Map từ giá trị -> trọng số (sẽ được normalize)
   */
  def skewed(name: String, distribution: Map[String, Double]): SkewedStringFieldSpec =
    SkewedStringFieldSpec(name, distribution)

  /** Tạo trường Long với khoảng uniform. */
  def boundedLong(name: String, min: Long, max: Long): BoundedLongFieldSpec =
    BoundedLongFieldSpec(name, min, max)

  /** Tạo trường Double với khoảng uniform. */
  def bounded(name: String, min: Double, max: Double): BoundedDoubleFieldSpec =
    BoundedDoubleFieldSpec(name, min, max)

  /** Tạo trường Integer với khoảng uniform. */
  def boundedInt(name: String, min: Int, max: Int): BoundedIntFieldSpec =
    BoundedIntFieldSpec(name, min, max)

  /** Tạo trường Double có thể null. */
  def nullableDouble(name: String, nullRate: Double = 0.2, min: Double = 0.0, max: Double = 1000.0): NullableDoubleFieldSpec =
    NullableDoubleFieldSpec(name, nullRate, min, max)

  /** Tạo trường Date. */
  def date(name: String, startYear: Int = 2020, endYear: Int = 2025): DateFieldSpec =
    DateFieldSpec(name, startYear, endYear)

  /** Tạo trường JSON String. */
  def json(name: String, keys: List[String] = List("device", "os", "ip", "session_id")): JsonStringFieldSpec =
    JsonStringFieldSpec(name, keys)

  /** Tạo trường Array[String]. */
  def array(name: String, elementValues: List[String] = List("tag_a", "tag_b", "tag_c"), minLen: Int = 1, maxLen: Int = 3): ArrayStringFieldSpec =
    ArrayStringFieldSpec(name, elementValues, minLen, maxLen)

  /** Tạo trường Boolean. */
  def boolean(name: String, trueRate: Double = 0.5): BooleanFieldSpec =
    BooleanFieldSpec(name, trueRate)

  /**
   * Tạo trường EventTime (Timestamp) cho Streaming.
   *
   * @param name          Tên trường
   * @param lateEventRate Tỷ lệ sự kiện trễ (0.0 - 1.0)
   */
  def eventTime(name: String, lateEventRate: Double = 0.0): EventTimeFieldSpec =
    EventTimeFieldSpec(name, lateEventRate)

  /**
   * Tạo trường String có thể null.
   *
   * @param name     Tên trường
   * @param nullRate Tỷ lệ null (0.0 - 1.0)
   */
  def nullable(name: String, nullRate: Double = 0.2): NullableStringFieldSpec =
    NullableStringFieldSpec(name, nullRate)

  /**
   * Tạo trường Long có thể null.
   */
  def nullableLong(name: String, nullRate: Double = 0.2, min: Long = 0L, max: Long = 1000000L): NullableLongFieldSpec =
    NullableLongFieldSpec(name, nullRate, min, max)

  /**
   * Tạo trường Enum với phân phối uniform.
   *
   * @param name   Tên trường
   * @param values Danh sách giá trị hợp lệ
   */
  def enum(name: String, values: List[String]): EnumFieldSpec =
    EnumFieldSpec(name, values)
}

// ─────────────────────────────────────────────────────────────────────────────
// DataSpecification companion object - pre-built specs
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Companion object cung cấp một số DataSpecification mẫu.
 *
 * Các spec này phản ánh các kịch bản dữ liệu thực tế:
 *  - E-commerce transactions (Data Skew + Late Events + Null)
 *  - IoT sensor readings (Late Events + Out-of-order)
 *  - Ad click events (Data Skew)
 *  - Clean data (không có phenomenon, dùng cho Track A)
 */
object DataSpecification {

  /**
   * Dataset giao dịch e-commerce với Data Skew + Late Events + Null-heavy.
   * Dùng để kiểm tra khả năng xử lý Data Skew (80% US) và Late Events (15%).
   */
  def ecommerceTransactions(rowCount: Int = 50000, seed: Long = 42L): DataSpecification =
    DataSpecification(
      name = "ecommerce_transactions",
      description = "E-commerce transaction events with geographic skew and late arrivals",
      fields = List(
        FieldSpec.uuid("transaction_id"),
        FieldSpec.skewed("country", Map(
          "US" -> 80.0, "IN" -> 10.0, "UK" -> 5.0,
          "VN" -> 2.0, "JP" -> 2.0, "FR" -> 1.0
        )),
        FieldSpec.uuid("user_id"),
        FieldSpec.bounded("amount", 1.0, 9999.99),
        FieldSpec.eventTime("event_time", lateEventRate = 0.15),
        FieldSpec.enum("status", List("PENDING", "COMPLETED", "FAILED", "REFUNDED")),
        FieldSpec.nullable("metadata", nullRate = 0.20)
      ),
      phenomena = DataPhenomena(
        skewFactor = 0.80,
        lateEventRate = 0.15,
        nullRate = 0.20
      ),
      rowCount = rowCount,
      randomSeed = seed
    )

  /**
   * Dataset IoT sensor readings với Late Events và Out-of-order Events.
   */
  def iotSensorReadings(rowCount: Int = 100000, seed: Long = 42L): DataSpecification =
    DataSpecification(
      name = "iot_sensor_readings",
      description = "IoT sensor data with out-of-order events and missing values",
      fields = List(
        FieldSpec.uuid("sensor_id"),
        FieldSpec.skewed("region", Map(
          "NORTH" -> 40.0, "SOUTH" -> 30.0, "EAST" -> 20.0, "WEST" -> 10.0
        )),
        FieldSpec.bounded("temperature", -20.0, 80.0),
        FieldSpec.bounded("humidity", 0.0, 100.0),
        FieldSpec.eventTime("reading_time", lateEventRate = 0.05),
        FieldSpec.nullable("battery_level", nullRate = 0.30),
        FieldSpec.boolean("is_anomaly", trueRate = 0.02)
      ),
      phenomena = DataPhenomena(
        skewFactor = 0.40,
        lateEventRate = 0.05,
        nullRate = 0.30,
        outOfOrderEvents = true
      ),
      rowCount = rowCount,
      randomSeed = seed
    )

  /**
   * Dataset ad click events với Data Skew cao (one hot campaign).
   */
  def adClickEvents(rowCount: Int = 200000, seed: Long = 42L): DataSpecification =
    DataSpecification(
      name = "ad_click_events",
      description = "Ad click events with severe campaign skew",
      fields = List(
        FieldSpec.uuid("click_id"),
        FieldSpec.uuid("user_id"),
        FieldSpec.skewed("campaign_id", Map(
          "CAMPAIGN_001" -> 70.0, "CAMPAIGN_002" -> 15.0,
          "CAMPAIGN_003" -> 10.0, "OTHERS"       ->  5.0
        )),
        FieldSpec.skewed("device_type", Map(
          "MOBILE" -> 65.0, "DESKTOP" -> 30.0, "TABLET" -> 5.0
        )),
        FieldSpec.bounded("bid_price", 0.01, 50.0),
        FieldSpec.eventTime("click_time", lateEventRate = 0.08),
        FieldSpec.boolean("converted", trueRate = 0.03),
        FieldSpec.nullable("user_segment", nullRate = 0.40)
      ),
      phenomena = DataPhenomena(
        skewFactor = 0.70,
        lateEventRate = 0.08,
        nullRate = 0.40
      ),
      rowCount = rowCount,
      randomSeed = seed
    )

  /**
   * Dataset sạch (clean) không có phenomenon.
   * Dùng cho Track A - Logic Generation để kiểm tra functional correctness đơn thuần.
   */
  def cleanData(rowCount: Int = 10000, seed: Long = 42L): DataSpecification =
    DataSpecification(
      name = "clean_data",
      description = "Clean, balanced dataset with no anomalies - for Track A testing",
      fields = List(
        FieldSpec.uuid("id"),
        FieldSpec.enum("category", List("A", "B", "C", "D")),
        FieldSpec.bounded("value", 1.0, 1000.0),
        FieldSpec.boundedLong("quantity", 1L, 100L),
        FieldSpec.boolean("is_active")
      ),
      phenomena = DataPhenomena(),
      rowCount = rowCount,
      randomSeed = seed
    )

  /**
   * Dataset Slowly Changing Dimensions (SCD Type 2).
   */
  def slowlyChangingDimensions(rowCount: Int = 30000, seed: Long = 42L): DataSpecification =
    DataSpecification(
      name = "slowly_changing_dimensions",
      description = "Customer profile updates over time (SCD Type 2 scenario)",
      fields = List(
        FieldSpec.uuid("customer_id"),
        FieldSpec.randomString("name", 5, 15),
        FieldSpec.skewed("tier", Map("GOLD" -> 20.0, "SILVER" -> 30.0, "BRONZE" -> 50.0)),
        FieldSpec.date("effective_date", 2022, 2025),
        FieldSpec.json("contact_info", List("email", "phone", "address")),
        FieldSpec.boolean("is_current", trueRate = 0.3)
      ),
      phenomena = DataPhenomena(
        nullRate = 0.10,
        schemaEvolution = true
      ),
      rowCount = rowCount,
      randomSeed = seed
    )

  /**
   * Dataset Giao dịch tài chính phát hiện gian lận.
   */
  def financialTransactions(rowCount: Int = 80000, seed: Long = 42L): DataSpecification =
    DataSpecification(
      name = "financial_transactions",
      description = "High-frequency financial transfers with fraud indicators and heavy skew",
      fields = List(
        FieldSpec.uuid("transfer_id"),
        FieldSpec.skewed("source_account", Map("ACC_VIP" -> 60.0, "ACC_REGULAR" -> 30.0, "ACC_NEW" -> 10.0)),
        FieldSpec.uuid("target_account"),
        FieldSpec.bounded("amount", 10.0, 500000.0),
        FieldSpec.eventTime("transfer_time", lateEventRate = 0.02),
        FieldSpec.boolean("is_flagged", trueRate = 0.01),
        FieldSpec.array("risk_tags", List("HIGH_AMOUNT", "NEW_IP", "LATE_NIGHT", "FOREIGN_GEO"))
      ),
      phenomena = DataPhenomena(
        skewFactor = 0.60,
        lateEventRate = 0.02
      ),
      rowCount = rowCount,
      randomSeed = seed
    )

  /**
   * Dataset Streaming Sessionization / Sliding Window Analytics.
   */
  def streamingSessionData(rowCount: Int = 60000, seed: Long = 42L): DataSpecification =
    DataSpecification(
      name = "streaming_session_data",
      description = "User activity stream for session window analytics",
      fields = List(
        FieldSpec.uuid("session_id"),
        FieldSpec.uuid("user_id"),
        FieldSpec.enum("action", List("VIEW", "ADD_TO_CART", "CHECKOUT", "LEAVE")),
        FieldSpec.eventTime("event_time", lateEventRate = 0.20),
        FieldSpec.boundedInt("page_depth", 1, 50),
        FieldSpec.nullableDouble("dwell_time_sec", nullRate = 0.15, min = 0.5, max = 300.0)
      ),
      phenomena = DataPhenomena(
        skewFactor = 0.30,
        lateEventRate = 0.20,
        nullRate = 0.15,
        outOfOrderEvents = true
      ),
      rowCount = rowCount,
      randomSeed = seed
    )
}
