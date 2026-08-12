package scalacodebench.core

/**
 * Kết quả đánh giá một bài toán benchmark.
 * 
 * ScalaCodeBench đánh giá mô hình trên hai khía cạnh độc lập:
 * 
 * '''Track A - Logic Generation:'''
 * Đánh giá khả năng sinh mã đúng chức năng (functional correctness).
 * Mô hình cần hiểu yêu cầu nghiệp vụ và chuyển đổi thành Scala/Spark code hợp lệ.
 * 
 * '''Track B - Data Engineering Reasoning:'''
 * Đánh giá chất lượng vận hành của lời giải trong môi trường phân tán.
 * Các lời giải khác nhau có thể tạo ra cùng kết quả nhưng có hiệu năng khác biệt.
 * 
 * @param isLogicCorrect         Lời giải có tạo ra kết quả đúng 100% không (Track A)
 * @param errorMessage           Thông báo lỗi nếu có (compile error, runtime error, OOM...)
 * @param executionTimeMs        Tổng thời gian thực thi (ms)
 * @param shuffleReadBytes       Tổng dữ liệu đọc từ shuffle (bytes)
 * @param shuffleWriteBytes      Tổng dữ liệu ghi vào shuffle (bytes)
 * @param spillBytes             Tổng dữ liệu spill (memory + disk) (bytes)
 * @param taskDurationVariance   Phương sai thời gian thực thi giữa các task (phát hiện data skew)
 * @param peakMemoryUsageMB      Mức sử dụng bộ nhớ cực đại (MB)
 * @param compilationSuccess     Mã nguồn có biên dịch thành công không
 * @param robustnessScore        Điểm khả năng chịu lỗi (0.0 - 1.0)
 * 
 * @see [[scalacodebench.core.BenchmarkEvaluator]] để biết cách tạo EvaluationResult
 * @see [[scalacodebench.telemetry.TelemetryListener]] để biết cách thu thập metrics
 * @see [[scalacodebench.telemetry.MetricsAnalyzer]] để biết cách tính điểm Track B
 */
case class EvaluationResult(
  // Track A: Logic Generation
  isLogicCorrect: Boolean,
  errorMessage: Option[String],
  compilationSuccess: Boolean = true,
  
  // Track B: Resource Efficiency
  executionTimeMs: Long,
  shuffleReadBytes: Long,
  shuffleWriteBytes: Long,
  spillBytes: Long,
  taskDurationVariance: Double,
  peakMemoryUsageMB: Double = 0.0,
  
  // Track B: System Robustness
  robustnessScore: Double = 1.0
) {
  
  /**
   * Tính tổng dữ liệu shuffle (read + write) theo MB.
   */
  def totalShuffleMB: Double = (shuffleReadBytes + shuffleWriteBytes) / 1024.0 / 1024.0
  
  /**
   * Tính tổng dữ liệu spill theo MB.
   */
  def spillMB: Double = spillBytes / 1024.0 / 1024.0
  
  /**
   * Điểm Track A: 1.0 nếu đúng, 0.0 nếu sai.
   */
  def logicScore: Double = if (isLogicCorrect) 1.0 else 0.0
  
  /**
   * Điểm Track B tổng hợp (trung bình của efficiency và robustness).
   * Chỉ tính khi logic đúng.
   */
  def engineeringScore: Double = {
    if (!isLogicCorrect) 0.0
    else (efficiencyScore + robustnessScore) / 2.0
  }
  
  /**
   * Điểm hiệu suất (efficiency): càng ít shuffle, spill, time variance thì càng cao.
   * Score được chuẩn hóa từ 0.0 đến 1.0.
   */
  def efficiencyScore: Double = {
    if (!isLogicCorrect) return 0.0
    
    // Penalty factors (càng lớn càng tệ)
    val shufflePenalty = Math.min(1.0, totalShuffleMB / 1000.0) // normalize by 1GB
    val spillPenalty = Math.min(1.0, spillMB / 500.0)          // normalize by 500MB
    val variancePenalty = Math.min(1.0, taskDurationVariance / 10000.0) // normalize
    val memoryPenalty = Math.min(1.0, peakMemoryUsageMB / 2000.0) // normalize by 2GB
    
    val totalPenalty = (shufflePenalty + spillPenalty + variancePenalty + memoryPenalty) / 4.0
    Math.max(0.0, 1.0 - totalPenalty)
  }
  
  /**
   * Điểm tổng hợp (Overall Score): trung bình có trọng số của Logic và Engineering.
   * Logic chiếm 70%, Engineering chiếm 30%.
   */
  def overallScore: Double = {
    0.7 * logicScore + 0.3 * engineeringScore
  }
  
  /**
   * In báo cáo chi tiết ra console.
   */
  def printReport(): Unit = {
    println("=" * 70)
    println("SCALACODEBENCH EVALUATION REPORT")
    println("=" * 70)
    
    // Track A
    println("\n[Track A] Logic Generation")
    println("-" * 70)
    println(f"  Correctness       : ${if (isLogicCorrect) "✓ PASS" else "✗ FAIL"}")
    println(f"  Compilation       : ${if (compilationSuccess) "✓ SUCCESS" else "✗ FAILED"}")
    errorMessage.foreach { err =>
      println(f"  Error Message     : $err")
    }
    println(f"  Logic Score       : ${logicScore * 100}%.1f%%")
    
    // Track B - chỉ hiển thị nếu logic đúng
    if (isLogicCorrect) {
      println("\n[Track B] Data Engineering Reasoning")
      println("-" * 70)
      
      // Resource Efficiency
      println("  Resource Efficiency:")
      println(f"    Execution Time     : ${executionTimeMs} ms")
      println(f"    Shuffle Total      : ${totalShuffleMB}%.2f MB")
      println(f"      - Read           : ${shuffleReadBytes / 1024.0 / 1024.0}%.2f MB")
      println(f"      - Write          : ${shuffleWriteBytes / 1024.0 / 1024.0}%.2f MB")
      println(f"    Spill Total        : ${spillMB}%.2f MB")
      println(f"    Task Variance      : ${taskDurationVariance}%.2f ms²")
      println(f"    Peak Memory        : ${peakMemoryUsageMB}%.2f MB")
      println(f"    Efficiency Score   : ${efficiencyScore * 100}%.1f%%")
      
      // System Robustness
      println("\n  System Robustness:")
      println(f"    Robustness Score   : ${robustnessScore * 100}%.1f%%")
      
      // Track B Overall
      println(f"\n  Engineering Score  : ${engineeringScore * 100}%.1f%%")
    }
    
    // Overall
    println("\n" + "=" * 70)
    println(f"OVERALL SCORE: ${overallScore * 100}%.1f%%")
    println("=" * 70 + "\n")
  }
  
  /**
   * Trả về chuỗi tóm tắt 1 dòng.
   */
  def summaryString: String = {
    val passStr = if (isLogicCorrect) "PASS" else "FAIL"
    f"[$passStr] Logic: ${logicScore * 100}%.1f%% | Eng: ${engineeringScore * 100}%.1f%% | Overall: ${overallScore * 100}%.1f%% | Time: ${executionTimeMs}ms"
  }

  /**
   * Chuyển đổi kết quả thành Map định dạng key-value.
   */
  def toSummaryMap: Map[String, Any] = Map(
    "isLogicCorrect" -> isLogicCorrect,
    "compilationSuccess" -> compilationSuccess,
    "errorMessage" -> errorMessage.orNull,
    "executionTimeMs" -> executionTimeMs,
    "shuffleReadBytes" -> shuffleReadBytes,
    "shuffleWriteBytes" -> shuffleWriteBytes,
    "spillBytes" -> spillBytes,
    "taskDurationVariance" -> taskDurationVariance,
    "peakMemoryUsageMB" -> peakMemoryUsageMB,
    "robustnessScore" -> robustnessScore,
    "logicScore" -> logicScore,
    "efficiencyScore" -> efficiencyScore,
    "engineeringScore" -> engineeringScore,
    "overallScore" -> overallScore
  )

  /**
   * Export kết quả dưới dạng JSON string để lưu trữ hoặc truyền tải.
   */
  def toJson: String = {
    s"""{
       |  "isLogicCorrect": $isLogicCorrect,
       |  "compilationSuccess": $compilationSuccess,
       |  "errorMessage": ${errorMessage.map(e => s""""$e"""").getOrElse("null")},
       |  "executionTimeMs": $executionTimeMs,
       |  "shuffleReadBytes": $shuffleReadBytes,
       |  "shuffleWriteBytes": $shuffleWriteBytes,
       |  "spillBytes": $spillBytes,
       |  "taskDurationVariance": $taskDurationVariance,
       |  "peakMemoryUsageMB": $peakMemoryUsageMB,
       |  "robustnessScore": $robustnessScore,
       |  "logicScore": $logicScore,
       |  "efficiencyScore": $efficiencyScore,
       |  "engineeringScore": $engineeringScore,
       |  "overallScore": $overallScore
       |}""".stripMargin
  }

  /**
   * Lưu báo cáo kết quả ra file JSON đĩa.
   */
  def saveJsonReport(outputPath: String): Unit = {
    val path = java.nio.file.Paths.get(outputPath)
    Option(path.getParent).foreach { parent =>
      if (!java.nio.file.Files.exists(parent)) java.nio.file.Files.createDirectories(parent)
    }
    java.nio.file.Files.write(path, toJson.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    println(s"[EvaluationResult] Saved JSON report to: $outputPath")
  }
}

/**
 * Companion object với các factory methods tiện ích.
 */
object EvaluationResult {
  
  /**
   * Tạo kết quả cho trường hợp compilation failed.
   */
  def compilationFailed(errorMessage: String): EvaluationResult = {
    EvaluationResult(
      isLogicCorrect = false,
      errorMessage = Some(errorMessage),
      compilationSuccess = false,
      executionTimeMs = 0,
      shuffleReadBytes = 0,
      shuffleWriteBytes = 0,
      spillBytes = 0,
      taskDurationVariance = 0.0,
      peakMemoryUsageMB = 0.0,
      robustnessScore = 0.0
    )
  }
  
  /**
   * Tạo kết quả cho trường hợp runtime error.
   */
  def runtimeError(errorMessage: String, executionTimeMs: Long): EvaluationResult = {
    EvaluationResult(
      isLogicCorrect = false,
      errorMessage = Some(errorMessage),
      compilationSuccess = true,
      executionTimeMs = executionTimeMs,
      shuffleReadBytes = 0,
      shuffleWriteBytes = 0,
      spillBytes = 0,
      taskDurationVariance = 0.0,
      peakMemoryUsageMB = 0.0,
      robustnessScore = 0.0
    )
  }
  
  /**
   * Tạo kết quả cho trường hợp timeout.
   */
  def timeout(timeoutMs: Long): EvaluationResult = {
    EvaluationResult(
      isLogicCorrect = false,
      errorMessage = Some(s"Execution timeout after ${timeoutMs}ms"),
      compilationSuccess = true,
      executionTimeMs = timeoutMs,
      shuffleReadBytes = 0,
      shuffleWriteBytes = 0,
      spillBytes = 0,
      taskDurationVariance = 0.0,
      peakMemoryUsageMB = 0.0,
      robustnessScore = 0.0
    )
  }
}
