package scalacodebench.generator

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.util.Random

/**
 * Sinh DataFrame thực tế từ một [[DataSpecification]].
 *
 * DatasetBuilder là cầu nối giữa đặc tả dữ liệu (DataSpecification)
 * và dữ liệu thực tế (DataFrame). Nó hiện thực hóa ý tưởng Property-based
 * Data Generation: thay vì lưu file CSV cố định, chúng ta lưu đặc tả và
 * sinh dữ liệu on-demand.
 *
 * '''Đảm bảo tái lập (Reproducibility):'''
 * Khi cùng một [[DataSpecification]] và `randomSeed`, DatasetBuilder luôn
 * sinh ra cùng một bộ dữ liệu. Điều này đảm bảo mọi mô hình được đánh giá
 * trên cùng dữ liệu đầu vào.
 *
 * '''Các loại hiện tượng được sinh:'''
 *  - '''Data Skew:''' Dùng [[SkewedStringFieldSpec]] với trọng số lệch
 *  - '''Late Events:''' Dùng [[EventTimeFieldSpec]] với `lateEventRate`
 *  - '''Null-heavy Data:''' Dùng [[NullableStringFieldSpec]] với `nullRate`
 *  - '''Enum Fields:''' Dùng [[EnumFieldSpec]] với danh sách giá trị cố định
 *
 * '''Cách sử dụng:'''
 * {{{
 * val builder = new DatasetBuilder(spark)
 *
 * // Sinh dataset từ spec có sẵn
 * val df = builder.build(DataSpecification.ecommerceTransactions())
 *
 * // Sinh nhiều bộ dữ liệu với seed khác nhau
 * val datasets = builder.buildMultiple(spec, seeds = List(42L, 123L, 999L))
 *
 * // Lưu dataset ra file
 * builder.buildAndSave(spec, outputPath = "/tmp/datasets/ecommerce")
 * }}}
 *
 * @param spark SparkSession dùng để tạo DataFrame
 *
 * @see [[DataSpecification]] để biết cách định nghĩa spec
 * @see [[FieldSpec]] để biết các loại field được hỗ trợ
 */
class DatasetBuilder(spark: SparkSession) {

  import spark.implicits._

  /**
   * Sinh DataFrame từ một [[DataSpecification]].
   *
   * Quá trình sinh:
   *  1. Xây dựng Spark schema từ danh sách [[FieldSpec]]
   *  2. Sinh từng Row bằng Random với seed cố định
   *  3. Tạo DataFrame từ Seq[Row] và schema
   *
   * @param spec DataSpecification mô tả dữ liệu cần sinh
   * @return DataFrame với schema và dữ liệu theo đặc tả
   */
  def build(spec: DataSpecification): DataFrame = {
    val schema   = buildSchema(spec.fields)
    val rng      = new Random(spec.randomSeed)
    val baseRows = (0 until spec.rowCount).map(_ => buildRow(spec.fields, rng))

    // Xử lý Schema Evolution (nếu được bật): 10% bản ghi được inject drift/nulls
    val evolvedRows = if (spec.phenomena.schemaEvolution) {
      baseRows.map { row =>
        if (rng.nextDouble() < 0.10) {
          val seq = row.toSeq.zipWithIndex.map { case (v, idx) =>
            val field = spec.fields(idx)
            if (field.nullable && rng.nextDouble() < 0.50) null
            else v
          }
          Row.fromSeq(seq)
        } else row
      }
    } else baseRows

    // Xử lý Out-of-Order Events (nếu được bật): xáo trộn thứ tự dòng
    val finalRows = if (spec.phenomena.outOfOrderEvents) {
      rng.shuffle(evolvedRows)
    } else evolvedRows

    spark.createDataFrame(spark.sparkContext.parallelize(finalRows), schema)
  }

  /**
   * Sinh nhiều DataFrame từ cùng một spec với các seed khác nhau.
   * Hữu ích cho Robustness testing - chạy giải pháp trên nhiều bộ dữ liệu.
   *
   * @param spec  DataSpecification gốc
   * @param seeds Danh sách random seed
   * @return Map từ seed -> DataFrame
   */
  def buildMultiple(spec: DataSpecification, seeds: List[Long]): Map[Long, DataFrame] = {
    seeds.map { seed =>
      seed -> build(spec.withSeed(seed))
    }.toMap
  }

  /**
   * Sinh DataFrame và lưu ra file Parquet.
   *
   * @param spec       DataSpecification mô tả dữ liệu
   * @param outputPath Đường dẫn thư mục output
   * @param format     Định dạng file ("parquet", "csv", "json")
   */
  def buildAndSave(
    spec: DataSpecification,
    outputPath: String,
    format: String = "parquet"
  ): Unit = {
    val df   = build(spec)
    val path = s"$outputPath/${spec.name}"
    df.write.mode("overwrite").format(format).save(path)
    println(s"[DatasetBuilder] Saved ${spec.rowCount} rows to $path ($format)")
  }

  /**
   * Sinh cả Input Dataset lẫn Ground Truth cho một benchmark item.
   *
   * Đây là bước 4 + 5 trong quy trình xây dựng benchmark:
   * Dataset Generation → Ground Truth Generation.
   *
   * @param spec           DataSpecification cho input
   * @param referenceLogic Hàm tham chiếu (Reference Pipeline) sinh Ground Truth
   * @param outputDir      Thư mục root để lưu output
   * @return Tuple (inputDF, groundTruthDF)
   */
  def buildWithGroundTruth(
    spec: DataSpecification,
    referenceLogic: DataFrame => DataFrame,
    outputDir: Option[String] = None
  ): (DataFrame, DataFrame) = {
    println(s"[DatasetBuilder] Building input dataset: ${spec.name} (${spec.rowCount} rows, seed=${spec.randomSeed})")
    val inputDF = build(spec)
    inputDF.cache()

    println(s"[DatasetBuilder] Running reference pipeline to generate ground truth...")
    val groundTruthDF = referenceLogic(inputDF)
    groundTruthDF.cache()

    // Trigger actions để đảm bảo dữ liệu đã được tính
    val inputCount = inputDF.count()
    val gtCount    = groundTruthDF.count()
    println(s"[DatasetBuilder] Input rows: $inputCount | Ground truth rows: $gtCount")

    outputDir.foreach { dir =>
      inputDF.write.mode("overwrite").parquet(s"$dir/${spec.name}/input")
      groundTruthDF.write.mode("overwrite").parquet(s"$dir/${spec.name}/ground_truth")
      println(s"[DatasetBuilder] Saved to $dir/${spec.name}/")
    }

    (inputDF, groundTruthDF)
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Private helpers
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Chuyển đổi danh sách [[FieldSpec]] thành Spark [[StructType]].
   */
  private def buildSchema(fields: List[FieldSpec]): StructType = {
    StructType(fields.map { f =>
      val sparkType = f match {
        case _: UuidFieldSpec           => StringType
        case _: RandomStringFieldSpec   => StringType
        case _: SkewedStringFieldSpec   => StringType
        case _: EnumFieldSpec           => StringType
        case _: NullableStringFieldSpec  => StringType
        case _: BoundedLongFieldSpec    => LongType
        case _: NullableLongFieldSpec   => LongType
        case _: BoundedDoubleFieldSpec  => DoubleType
        case _: NullableDoubleFieldSpec => DoubleType
        case _: BoundedIntFieldSpec     => IntegerType
        case _: DateFieldSpec           => DateType
        case _: JsonStringFieldSpec     => StringType
        case _: ArrayStringFieldSpec    => ArrayType(StringType)
        case _: BooleanFieldSpec        => BooleanType
        case _: EventTimeFieldSpec      => TimestampType
      }
      StructField(f.name, sparkType, nullable = f.nullable)
    })
  }

  /**
   * Sinh một Row dữ liệu theo danh sách [[FieldSpec]] và RNG.
   */
  private def buildRow(fields: List[FieldSpec], rng: Random): Row = {
    Row.fromSeq(fields.map(f => generateValue(f, rng)))
  }

  /**
   * Sinh một giá trị cho một [[FieldSpec]] cụ thể.
   *
   * Pattern match trên từng subtype của FieldSpec để áp dụng
   * đúng distribution logic.
   */
  private def generateValue(spec: FieldSpec, rng: Random): Any = spec match {

    case _: UuidFieldSpec =>
      generateDeterministicUuid(rng)

    case s: RandomStringFieldSpec =>
      val len = s.minLength + rng.nextInt(s.maxLength - s.minLength + 1)
      rng.alphanumeric.take(len).mkString

    case s: SkewedStringFieldSpec =>
      sampleWeighted(s.distribution, rng)

    case s: EnumFieldSpec =>
      s.values(rng.nextInt(s.values.size))

    case s: NullableStringFieldSpec =>
      if (rng.nextDouble() < s.nullRate) null
      else {
        val len = s.minLen + rng.nextInt(s.maxLen - s.minLen + 1)
        rng.alphanumeric.take(len).mkString
      }

    case s: BoundedLongFieldSpec =>
      s.min + (rng.nextDouble() * (s.max - s.min)).toLong

    case s: NullableLongFieldSpec =>
      if (rng.nextDouble() < s.nullRate) null
      else s.min + (rng.nextDouble() * (s.max - s.min)).toLong

    case s: BoundedDoubleFieldSpec =>
      s.min + rng.nextDouble() * (s.max - s.min)

    case s: NullableDoubleFieldSpec =>
      if (rng.nextDouble() < s.nullRate) null
      else s.min + rng.nextDouble() * (s.max - s.min)

    case s: BoundedIntFieldSpec =>
      s.min + rng.nextInt(s.max - s.min + 1)

    case s: DateFieldSpec =>
      val year  = s.startYear + rng.nextInt(s.endYear - s.startYear + 1)
      val month = 1 + rng.nextInt(12)
      val day   = 1 + rng.nextInt(28)
      java.sql.Date.valueOf(f"$year%04d-$month%02d-$day%02d")

    case s: JsonStringFieldSpec =>
      val fieldsStr = s.keys.map { k =>
        s""""$k":"val_${rng.nextInt(1000)}""""
      }.mkString(",")
      s"{$fieldsStr}"

    case s: ArrayStringFieldSpec =>
      val len = s.minLen + rng.nextInt(s.maxLen - s.minLen + 1)
      Seq.fill(len)(s.elementValues(rng.nextInt(s.elementValues.size)))

    case s: BooleanFieldSpec =>
      rng.nextDouble() < s.trueRate

    case s: EventTimeFieldSpec =>
      generateEventTimestamp(s, rng)
  }

  /**
   * Sinh Timestamp cho một EventTimeFieldSpec.
   *
   * Với xác suất `lateEventRate`, sinh timestamp trễ hơn watermark.
   * Ngược lại, sinh timestamp gần hiện tại (on-time event).
   */
  private def generateEventTimestamp(
    spec: EventTimeFieldSpec,
    rng: Random
  ): java.sql.Timestamp = {
    val now   = System.currentTimeMillis()
    val isLate = rng.nextDouble() < spec.lateEventRate

    val delayMs = if (isLate) {
      // Late event: trễ từ minLateDelayMs đến maxLateDelayMs
      val range = spec.maxLateDelayMs - spec.minLateDelayMs
      spec.minLateDelayMs + (rng.nextDouble() * range).toLong
    } else {
      // On-time event: sớm hơn now tối đa maxEarlyDelayMs
      (rng.nextDouble() * spec.maxEarlyDelayMs).toLong
    }

    new java.sql.Timestamp(now - delayMs)
  }

  private def generateDeterministicUuid(rng: Random): String = {
    val bytes = Array.fill(16)(0.toByte)
    rng.nextBytes(bytes)
    val msb = java.nio.ByteBuffer.wrap(bytes.slice(0, 8)).getLong
    val lsb = java.nio.ByteBuffer.wrap(bytes.slice(8, 16)).getLong
    f"${msb}%016x-${lsb & 0x00000000FFFFFFFFL}%08x-${(lsb >>> 32) & 0xFFFFFFFFL}%08x"
  }

  /**
   * Lấy mẫu ngẫu nhiên từ một phân phối có trọng số (weighted sampling).
   *
   * Thuật toán: cumulative sum + binary search.
   *
   * @param distribution Map từ giá trị -> trọng số (không cần normalize)
   * @param rng          Random number generator
   * @return Một giá trị được chọn theo trọng số tương ứng
   */
  private def sampleWeighted(distribution: Map[String, Double], rng: Random): String = {
    val items    = distribution.toList
    val total    = items.map(_._2).sum
    val roll     = rng.nextDouble() * total
    var cumul    = 0.0
    var result   = items.last._1   // fallback

    items.foreach { case (value, weight) =>
      cumul += weight
      if (roll <= cumul && result == items.last._1) {
        result = value
      }
    }
    result
  }
}

/**
 * Companion object cung cấp factory method tiện lợi.
 */
object DatasetBuilder {

  /**
   * Ghi một DataFrame ra file CSV bằng Java stdlib để tránh phụ thuộc Hadoop/WinUtils.
   */
  def writeDataFrameAsCsv(df: DataFrame, outputPath: String): Unit = {
    val path = Paths.get(outputPath)
    Option(path.getParent).foreach { parent =>
      if (!Files.exists(parent)) Files.createDirectories(parent)
    }

    val rows = df.collect()
    val header = df.columns.mkString(",")
    val builder = new StringBuilder
    builder.append(header).append(System.lineSeparator())

    rows.foreach { row =>
      val values = row.toSeq.map { value =>
        Option(value).map(_.toString).getOrElse("")
      }
      val escaped = values.map { value =>
        val normalized = value.replace("\"", "\"\"")
        if (normalized.contains(",") || normalized.contains("\"") || normalized.contains("\n")) {
          "\"" + normalized + "\""
        } else {
          normalized
        }
      }
      builder.append(escaped.mkString(",")).append(System.lineSeparator())
    }

    Files.write(path, builder.toString.getBytes(StandardCharsets.UTF_8))
  }

  /**
   * Ghi DataFrame ra file JSON bằng Java stdlib để tránh phụ thuộc Hadoop/WinUtils.
   */
  def writeDataFrameAsJson(df: DataFrame, outputPath: String): Unit = {
    val path = Paths.get(outputPath)
    Option(path.getParent).foreach { parent =>
      if (!Files.exists(parent)) Files.createDirectories(parent)
    }

    val jsonRows = df.toJSON.collect()
    val content  = jsonRows.mkString("[", "," + System.lineSeparator(), "]")
    Files.write(path, content.getBytes(StandardCharsets.UTF_8))
  }

  /**
   * Tạo DatasetBuilder và sinh ngay một DataFrame.
   *
   * {{{
   * val df = DatasetBuilder.build(spark, DataSpecification.ecommerceTransactions())
   * }}}
   */
  def build(spark: SparkSession, spec: DataSpecification): DataFrame =
    new DatasetBuilder(spark).build(spec)

  /**
   * Sinh và lưu tất cả các pre-built DataSpecification vào một thư mục.
   * Dùng trong bước "Dataset Generation" của quy trình xây dựng benchmark.
   *
   * @param spark     SparkSession
   * @param outputDir Thư mục gốc để lưu các dataset
   * @param rowCount  Số lượng bản ghi cho mỗi dataset
   * @param seed      Random seed
   */
  def buildAllPrebuilt(
    spark: SparkSession,
    outputDir: String,
    rowCount: Int = 50000,
    seed: Long = 42L
  ): Unit = {
    val builder = new DatasetBuilder(spark)
    val specs   = List(
      DataSpecification.ecommerceTransactions(rowCount, seed),
      DataSpecification.iotSensorReadings(rowCount, seed),
      DataSpecification.adClickEvents(rowCount, seed),
      DataSpecification.cleanData(rowCount, seed),
      DataSpecification.slowlyChangingDimensions(rowCount, seed),
      DataSpecification.financialTransactions(rowCount, seed),
      DataSpecification.streamingSessionData(rowCount, seed)
    )
    specs.foreach { spec =>
      println(s"\n[DatasetBuilder] Building: ${spec.name}")
      builder.buildAndSave(spec, outputDir)
    }
    println(s"\n[DatasetBuilder] Done. ${specs.size} datasets saved to $outputDir")
  }
}
