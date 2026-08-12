package scalacodebench.core

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import scalacodebench.telemetry.{MetricsAnalyzer, MetricsAnalyzerConfig, TelemetryListener}

import scala.util.control.NonFatal

/**
 * Thực hiện đánh giá một lời giải Spark/Scala trên hai khía cạnh:
 *
 * '''Track A - Logic Generation:'''
 * So sánh kết quả đầu ra của lời giải với Ground Truth (reference output).
 * Kiểm tra schema, số lượng dòng và nội dung dữ liệu.
 *
 * '''Track B - Data Engineering Reasoning:'''
 * Thu thập telemetry metrics trong quá trình thực thi (shuffle, spill, memory,
 * task duration variance) và chấm điểm bằng [[MetricsAnalyzer]].
 *
 * '''Thiết kế:'''
 * BenchmarkEvaluator không biết về LLM hay prompt. Nó chỉ nhận vào:
 *  - `inputDF`    : Dữ liệu đầu vào
 *  - `referenceDF`: Ground Truth đã được tính sẵn
 *  - `modelLogic` : Hàm biến đổi cần đánh giá
 *
 * Việc tách biệt này giúp:
 *  - Test độc lập từng thành phần
 *  - Dễ dàng thay thế logic so sánh
 *  - Tái sử dụng trong cả evaluation và robustness testing
 *
 * '''Cách sử dụng:'''
 * {{{
 * val result = BenchmarkEvaluator.evaluate(
 *   spark        = spark,
 *   inputDF      = inputDataFrame,
 *   referenceDF  = groundTruthDataFrame,
 *   modelLogic   = (df: DataFrame) => df.groupBy("country").sum("amount")
 * )
 * result.printReport()
 * }}}
 *
 * @see [[EvaluationResult]] để biết cấu trúc kết quả
 * @see [[TelemetryListener]] để biết cách thu thập metrics
 * @see [[MetricsAnalyzer]] để biết cách chấm điểm Track B
 */
object BenchmarkEvaluator {

  /**
   * Đánh giá một DataFrame transformation logic.
   *
   * Quy trình:
   *  1. Attach [[TelemetryListener]] vào SparkContext
   *  2. Chạy `modelLogic(inputDF)` và cache kết quả
   *  3. So sánh kết quả với `referenceDF` (Track A)
   *  4. Thu thập metrics từ listener (Track B)
   *  5. Chấm điểm Track B bằng [[MetricsAnalyzer]]
   *  6. Detach listener và trả về [[EvaluationResult]]
   *
   * @param spark          SparkSession hiện tại
   * @param inputDF        DataFrame đầu vào cho model
   * @param referenceDF    Ground Truth DataFrame (đã tính sẵn từ reference pipeline)
   * @param modelLogic     Hàm biến đổi cần đánh giá
   * @param analyzerConfig Cấu hình MetricsAnalyzer (thresholds, weights)
   * @return               [[EvaluationResult]] chứa điểm Track A và Track B
   */
  def evaluate(
    spark: SparkSession,
    inputDF: DataFrame,
    referenceDF: DataFrame,
    modelLogic: DataFrame => DataFrame,
    analyzerConfig: MetricsAnalyzerConfig = MetricsAnalyzerConfig.default
  ): EvaluationResult = {

    val listener = new TelemetryListener()
    spark.sparkContext.addSparkListener(listener)

    var isCorrect: Boolean         = false
    var errorMsg: Option[String]   = None
    var robustnessScore: Double    = 1.0

    try {
      println("[BenchmarkEvaluator] Running model logic...")
      val modelResultDF = modelLogic(inputDF).cache()
      modelResultDF.count() // Trigger Spark action để thu thập metrics

      // Track A: Kiểm tra tính đúng đắn
      val (correct, mismatchMsg) = compareDataFrames(referenceDF, modelResultDF)
      isCorrect = correct
      errorMsg  = mismatchMsg

      if (!isCorrect) {
        println(s"[BenchmarkEvaluator] Track A FAIL: ${mismatchMsg.getOrElse("Unknown mismatch")}")
      } else {
        println("[BenchmarkEvaluator] Track A PASS: Output matches ground truth.")
      }

      modelResultDF.unpersist()

    } catch {
      case e: OutOfMemoryError =>
        isCorrect = false
        errorMsg  = Some(s"Out-Of-Memory: ${e.getMessage}")
        robustnessScore = 0.0
        println(s"[BenchmarkEvaluator] OOM error: ${e.getMessage}")

      case NonFatal(e) =>
        isCorrect = false
        errorMsg  = Some(s"${e.getClass.getSimpleName}: ${e.getMessage}")
        robustnessScore = 0.0
        println(s"[BenchmarkEvaluator] Runtime error: ${e.getMessage}")

    } finally {
      spark.sparkContext.removeSparkListener(listener)
      Thread.sleep(300) // Đợi metrics được flush
    }

    // Track B: Chấm điểm efficiency từ telemetry
    val analyzer        = new MetricsAnalyzer(listener, analyzerConfig)
    val efficiencyScore = if (isCorrect) analyzer.calculateEfficiencyScore() else 0.0

    if (isCorrect) {
      println(f"[BenchmarkEvaluator] Track B Efficiency Score: ${efficiencyScore * 100}%.1f%%")
      val issues = analyzer.detectIssues()
      if (issues.nonEmpty) {
        println(s"[BenchmarkEvaluator] Performance issues detected:")
        issues.foreach(i => println(s"  [${i.severity}] ${i.category}: ${i.message}"))
      }
    }

    EvaluationResult(
      isLogicCorrect       = isCorrect,
      errorMessage         = errorMsg,
      compilationSuccess   = errorMsg.forall(!_.contains("compile")),
      executionTimeMs      = listener.getExecutionTime(),
      shuffleReadBytes     = listener.totalShuffleRead,
      shuffleWriteBytes    = listener.totalShuffleWrite,
      spillBytes           = listener.totalMemorySpill + listener.totalDiskSpill,
      taskDurationVariance = listener.getTaskDurationVariance(),
      peakMemoryUsageMB    = listener.getPeakMemoryMB(),
      robustnessScore      = robustnessScore
    )
  }

  // ─────────────────────────────────────────────────────────────────────────
  // DataFrame comparison
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * So sánh hai DataFrame để kiểm tra tính tương đương hoàn toàn.
   *
   * Kiểm tra theo thứ tự (fail-fast):
   *  1. Schema: tên cột và kiểu dữ liệu phải giống nhau (không phân biệt thứ tự cột)
   *  2. Row count: số dòng phải bằng nhau
   *  3. Data content: dùng `exceptAll` hai chiều để phát hiện dòng thừa/thiếu
   *
   * @param expected Ground Truth DataFrame
   * @param actual   Kết quả từ model
   * @return         (isEqual, errorMessage)
   */
  private[core] def compareDataFrames(
    expected: DataFrame,
    actual: DataFrame
  ): (Boolean, Option[String]) = {

    // Check 1: Schema
    val expectedFields = expected.schema.fields.sortBy(_.name)
    val actualFields   = actual.schema.fields.sortBy(_.name)

    if (expectedFields.map(_.name).toList != actualFields.map(_.name).toList) {
      val missing = expectedFields.map(_.name).toSet -- actualFields.map(_.name).toSet
      val extra   = actualFields.map(_.name).toSet -- expectedFields.map(_.name).toSet
      val msg = s"Schema mismatch. Missing columns: ${missing.mkString("[", ", ", "]")}. " +
                s"Extra columns: ${extra.mkString("[", ", ", "]")}."
      return (false, Some(msg))
    }

    if (expectedFields.map(f => (f.name, f.dataType)).toList !=
        actualFields.map(f => (f.name, f.dataType)).toList) {
      val typeMismatches = expectedFields.zip(actualFields)
        .filter { case (e, a) => e.dataType != a.dataType }
        .map { case (e, a) => s"${e.name}: expected ${e.dataType} but got ${a.dataType}" }
      val msg = s"Type mismatch: ${typeMismatches.mkString("; ")}"
      return (false, Some(msg))
    }

    // Check 2: Row count (cheap before data comparison)
    val expectedCount = expected.count()
    val actualCount   = actual.count()

    if (expectedCount != actualCount) {
      val msg = s"Row count mismatch: expected $expectedCount rows, got $actualCount rows."
      return (false, Some(msg))
    }

    // Check 3: Data content (align column order & apply floating point tolerance)
    import org.apache.spark.sql.types.{DoubleType, FloatType}
    val roundedCols = expectedFields.map { f =>
      f.dataType match {
        case DoubleType | FloatType => round(col(f.name), 4).as(f.name)
        case _                      => col(f.name)
      }
    }

    val expectedAligned = expected.select(roundedCols: _*)
    val actualAligned   = actual.select(roundedCols: _*)

    val missingDF   = expectedAligned.exceptAll(actualAligned)
    val extraDF     = actualAligned.exceptAll(expectedAligned)
    val missingRows = missingDF.count()
    val extraRows   = extraDF.count()

    if (missingRows > 0 || extraRows > 0) {
      val missingSample = missingDF.take(3).map(_.mkString(", ")).mkString(" | ")
      val extraSample   = extraDF.take(3).map(_.mkString(", ")).mkString(" | ")
      val msg = s"Data mismatch: $missingRows row(s) missing, $extraRows row(s) extra vs ground truth. " +
                s"Missing sample: [$missingSample]. Extra sample: [$extraSample]."
      return (false, Some(msg))
    }

    (true, None)
  }
}
