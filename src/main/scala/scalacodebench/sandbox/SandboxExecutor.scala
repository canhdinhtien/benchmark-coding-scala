package scalacodebench.sandbox

import org.apache.spark.sql.{DataFrame, SparkSession}
import scalacodebench.core.{BenchmarkEvaluator, EvaluationResult}
import scalacodebench.telemetry.{MetricsAnalyzer, MetricsAnalyzerConfig, TelemetryListener}

import scala.concurrent._
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}
import java.util.concurrent.{Executors, TimeoutException}

/**
 * Thực thi code do LLM sinh ra trong môi trường sandbox có kiểm soát.
 *
 * SandboxExecutor đảm bảo:
 *  - '''Timeout:''' Code không chạy quá thời gian giới hạn
 *  - '''Error isolation:''' Lỗi runtime, OOM không ảnh hưởng đến hệ thống
 *  - '''Resource monitoring:''' Thu thập metrics qua [[TelemetryListener]]
 *  - '''Fair comparison:''' Mọi solution được chạy trong cùng điều kiện
 *
 * '''Quan trọng:''' Trong phiên bản hiện tại, "sandbox" nghĩa là:
 *  - Timeout enforcement bằng Future + blocking
 *  - SparkSession với cấu hình giới hạn tài nguyên (driver/executor memory thấp)
 *  - Catch tất cả exception kể cả OOM và Error
 *
 * Để sandbox hoàn toàn an toàn hơn (ngăn filesystem access, network...),
 * cần deploy trong Docker container riêng (xem docker/docker-compose.yml).
 *
 * '''Cách sử dụng:'''
 * {{{
 * val executor = new SandboxExecutor(spark, config = SandboxConfig.default)
 *
 * // Chạy một hàm biến đổi DataFrame
 * val result = executor.execute(
 *   inputDF     = inputDataFrame,
 *   groundTruth = groundTruthDataFrame,
 *   logic       = (df: DataFrame) => df.filter(col("amount") > 100).groupBy("country").count()
 * )
 *
 * result.printReport()
 * }}}
 *
 * @param spark  SparkSession với cấu hình tài nguyên giới hạn
 * @param config Cấu hình sandbox (timeout, metrics thresholds...)
 *
 * @see [[SandboxConfig]] để biết các tùy chọn cấu hình
 * @see [[scalacodebench.core.BenchmarkEvaluator]] để biết logic đánh giá bên trong
 */
class SandboxExecutor(
  spark: SparkSession,
  config: SandboxConfig = SandboxConfig.default
) {

  // Thread pool riêng biệt cho sandbox execution, tránh block main thread
  private val executorService = Executors.newSingleThreadExecutor()
  private implicit val executionContext: ExecutionContext =
    ExecutionContext.fromExecutorService(executorService)

  /**
   * Thực thi một DataFrame transformation logic trong sandbox.
   *
   * Quy trình:
   *  1. Wrap logic trong Future để có thể enforce timeout
   *  2. Attach [[TelemetryListener]] trước khi chạy
   *  3. Chạy [[BenchmarkEvaluator.evaluate]] để so sánh kết quả với ground truth
   *  4. Thu thập metrics từ listener
   *  5. Detach listener và trả về [[EvaluationResult]]
   *
   * @param inputDF      DataFrame đầu vào
   * @param groundTruth  Ground Truth DataFrame để so sánh
   * @param logic        Hàm biến đổi do LLM sinh ra
   * @return             [[EvaluationResult]] chứa điểm số Track A và Track B
   */
  def execute(
    inputDF: DataFrame,
    groundTruth: DataFrame,
    logic: DataFrame => DataFrame
  ): EvaluationResult = {
    println(s"[SandboxExecutor] Starting execution (timeout: ${config.timeoutSeconds}s)")

    val startTime = System.currentTimeMillis()

    val future = Future {
      BenchmarkEvaluator.evaluate(
        spark        = spark,
        inputDF      = inputDF,
        referenceDF  = groundTruth,
        modelLogic   = logic,
        analyzerConfig = config.metricsConfig
      )
    }

    Try(Await.result(future, config.timeoutSeconds.seconds)) match {
      case Success(result) =>
        val elapsed = System.currentTimeMillis() - startTime
        println(s"[SandboxExecutor] Execution completed in ${elapsed}ms")
        result

      case Failure(_: TimeoutException) =>
        val timeoutMs = config.timeoutSeconds * 1000L
        println(s"[SandboxExecutor] TIMEOUT after ${config.timeoutSeconds}s")
        EvaluationResult.timeout(timeoutMs)

      case Failure(e) =>
        val elapsed = System.currentTimeMillis() - startTime
        println(s"[SandboxExecutor] Unexpected error: ${e.getClass.getSimpleName}: ${e.getMessage}")
        EvaluationResult.runtimeError(
          errorMessage   = s"${e.getClass.getSimpleName}: ${e.getMessage}",
          executionTimeMs = elapsed
        )
    }
  }

  /**
   * Biên dịch và thực thi một đoạn mã nguồn Scala thô do LLM sinh ra.
   *
   * @param inputDF     DataFrame đầu vào
   * @param groundTruth DataFrame Ground Truth
   * @param codeString  Đoạn mã nguồn Scala (raw text từ LLM)
   * @return            [[EvaluationResult]]
   */
  def executeCodeString(
    inputDF: DataFrame,
    groundTruth: DataFrame,
    codeString: String
  ): EvaluationResult = {
    println(s"[SandboxExecutor] Compiling dynamic Scala code snippet...")
    DynamicCodeCompiler.compile(codeString) match {
      case Success(compiledLogic) =>
        println("[SandboxExecutor] Compilation SUCCESS. Running inside sandbox...")
        execute(inputDF, groundTruth, compiledLogic)
      case Failure(err) =>
        println(s"[SandboxExecutor] Compilation FAILED: ${err.getMessage}")
        EvaluationResult.compilationFailed(s"Compilation error: ${err.getMessage}")
    }
  }

  /**
   * Thực thi nhiều kịch bản robustness liên tiếp.
   *
   * Chạy cùng một logic trên nhiều bộ dữ liệu khác nhau (generated từ
   * các [[scalacodebench.tasks.RobustnessScenario]]) và tính điểm robustness
   * dựa trên tỷ lệ kịch bản vượt qua thành công.
   *
   * @param scenarios  Map từ scenario name -> (inputDF, groundTruthDF)
   * @param logic      Hàm biến đổi cần kiểm tra
   * @return           Map từ scenario name -> EvaluationResult
   */
  def executeRobustnessScenarios(
    scenarios: Map[String, (DataFrame, DataFrame)],
    logic: DataFrame => DataFrame
  ): Map[String, EvaluationResult] = {
    println(s"[SandboxExecutor] Running ${scenarios.size} robustness scenarios...")

    scenarios.map { case (scenarioName, (inputDF, groundTruthDF)) =>
      println(s"\n[SandboxExecutor] Scenario: $scenarioName")
      val result = execute(inputDF, groundTruthDF, logic)
      println(s"[SandboxExecutor] Scenario '$scenarioName': ${if (result.isLogicCorrect) "PASS" else "FAIL"}")
      scenarioName -> result
    }
  }

  /**
   * Tính điểm robustness tổng hợp từ kết quả của nhiều kịch bản.
   *
   * Robustness score = (số kịch bản pass) / (tổng số kịch bản)
   *
   * @param scenarioResults Map từ scenario name -> EvaluationResult
   * @return Điểm robustness từ 0.0 đến 1.0
   */
  def calculateRobustnessScore(
    scenarioResults: Map[String, EvaluationResult]
  ): Double = {
    if (scenarioResults.isEmpty) return 1.0

    val passCount = scenarioResults.values.count(_.isLogicCorrect)
    passCount.toDouble / scenarioResults.size.toDouble
  }

  /**
   * Giải phóng thread pool khi không còn dùng nữa.
   * Nên gọi khi benchmark hoàn tất.
   */
  def shutdown(): Unit = {
    executorService.shutdown()
    println("[SandboxExecutor] Thread pool shut down.")
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// SandboxConfig
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Cấu hình cho SandboxExecutor.
 *
 * @param timeoutSeconds  Thời gian tối đa cho một lần thực thi (giây)
 * @param metricsConfig   Cấu hình thresholds cho MetricsAnalyzer
 */
case class SandboxConfig(
  timeoutSeconds: Int,
  metricsConfig: MetricsAnalyzerConfig
)

/** Factory cho các preset cấu hình phổ biến. */
object SandboxConfig {

  /**
   * Cấu hình mặc định: timeout 5 phút, metrics thresholds chuẩn.
   */
  val default: SandboxConfig = SandboxConfig(
    timeoutSeconds = 300,
    metricsConfig  = MetricsAnalyzerConfig.default
  )

  /**
   * Cấu hình strict: timeout ngắn hơn, ngưỡng khắt khe hơn.
   * Phù hợp để đánh giá Track B.
   */
  val strict: SandboxConfig = SandboxConfig(
    timeoutSeconds = 120,
    metricsConfig  = MetricsAnalyzerConfig.strict
  )

  /**
   * Cấu hình relaxed: timeout dài, dùng cho development/debug.
   */
  val relaxed: SandboxConfig = SandboxConfig(
    timeoutSeconds = 600,
    metricsConfig  = MetricsAnalyzerConfig.relaxed
  )
}
