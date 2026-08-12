package scalacodebench.telemetry

/**
 * Phân tích và chấm điểm Track B (Data Engineering Reasoning) từ telemetry metrics.
 * 
 * MetricsAnalyzer nhận metrics từ [[TelemetryListener]] và tính toán các điểm số
 * dựa trên các tiêu chí:
 * 
 * '''1. Resource Efficiency:'''
 * - Shuffle cost: Chi phí truyền dữ liệu giữa các executor
 * - Spill cost: Chi phí ghi dữ liệu ra disk khi memory không đủ
 * - Memory usage: Mức sử dụng bộ nhớ peak
 * - Task duration variance: Độ biến thiên thời gian thực thi (phát hiện data skew)
 * 
 * '''2. System Robustness:'''
 * - Task failure rate: Tỷ lệ task thất bại
 * - Error recovery: Khả năng xử lý lỗi
 * - Resource constraint handling: Khả năng hoạt động dưới giới hạn tài nguyên
 * 
 * Các điểm số được chuẩn hóa từ 0.0 (tệ nhất) đến 1.0 (tốt nhất).
 * 
 * '''Example:'''
 * {{{
 * val listener = new TelemetryListener()
 * spark.sparkContext.addSparkListener(listener)
 * 
 * // Run job
 * df.groupBy("key").count().collect()
 * 
 * // Analyze
 * val analyzer = new MetricsAnalyzer(listener)
 * val efficiencyScore = analyzer.calculateEfficiencyScore()
 * val robustnessScore = analyzer.calculateRobustnessScore()
 * 
 * println(s"Efficiency: ${efficiencyScore * 100}%")
 * println(s"Robustness: ${robustnessScore * 100}%")
 * }}}
 * 
 * @param listener TelemetryListener đã thu thập metrics
 * @param config   Cấu hình thresholds và weights
 */
class MetricsAnalyzer(
  val listener: TelemetryListener,
  val config: MetricsAnalyzerConfig = MetricsAnalyzerConfig.default
) {
  
  /**
   * Tính điểm Resource Efficiency tổng hợp (0.0 - 1.0).
   * 
   * Score cao nghĩa là:
   * - Ít shuffle data
   * - Không spill ra disk
   * - Task duration đồng đều (không data skew)
   * - Memory usage hợp lý
   */
  def calculateEfficiencyScore(): Double = {
    val shuffleScore = calculateShuffleScore()
    val spillScore = calculateSpillScore()
    val skewScore = calculateSkewScore()
    val memoryScore = calculateMemoryScore()
    
    // Weighted average
    val w = config.efficiencyWeights
    (
      shuffleScore * w.shuffle +
      spillScore * w.spill +
      skewScore * w.skew +
      memoryScore * w.memory
    ) / (w.shuffle + w.spill + w.skew + w.memory)
  }
  
  /**
   * Tính điểm Shuffle Cost (0.0 - 1.0).
   * 
   * Shuffle cost thấp là tốt. Score được tính theo công thức:
   * score = 1.0 - min(1.0, shuffleBytes / threshold)
   * 
   * @return 1.0 nếu không shuffle, giảm dần khi shuffle tăng
   */
  def calculateShuffleScore(): Double = {
    val totalShuffleBytes = listener.totalShuffleRead + listener.totalShuffleWrite
    val thresholdBytes = config.thresholds.shuffleMB * 1024.0 * 1024.0
    
    if (totalShuffleBytes == 0) {
      1.0
    } else {
      val ratio = totalShuffleBytes.toDouble / thresholdBytes
      Math.max(0.0, 1.0 - ratio)
    }
  }
  
  /**
   * Tính điểm Spill Cost (0.0 - 1.0).
   * 
   * Spill nghĩa là phải ghi dữ liệu ra disk vì memory không đủ,
   * đây là dấu hiệu của memory pressure và ảnh hưởng nghiêm trọng đến hiệu năng.
   * 
   * @return 1.0 nếu không spill, giảm dần khi spill tăng
   */
  def calculateSpillScore(): Double = {
    val totalSpillBytes = listener.totalMemorySpill + listener.totalDiskSpill
    val thresholdBytes = config.thresholds.spillMB * 1024.0 * 1024.0
    
    if (totalSpillBytes == 0) {
      1.0
    } else {
      val ratio = totalSpillBytes.toDouble / thresholdBytes
      Math.max(0.0, 1.0 - ratio)
    }
  }
  
  /**
   * Tính điểm Data Skew (0.0 - 1.0) dựa trên task duration variance.
   * 
   * Data skew xảy ra khi một số partition có nhiều dữ liệu hơn các partition khác,
   * dẫn đến một số task chạy lâu hơn rất nhiều.
   * 
   * Chúng ta sử dụng Coefficient of Variation (CV) để đo mức độ skew:
   * - CV < 0.2: Rất tốt (low skew)
   * - CV = 0.5: Trung bình
   * - CV > 1.0: Tệ (high skew)
   * 
   * @return 1.0 nếu không skew, giảm dần khi CV tăng
   */
  def calculateSkewScore(): Double = {
    val cv = listener.getTaskDurationCV()
    val threshold = config.thresholds.cvThreshold
    
    if (cv == 0.0) {
      1.0 // Perfect uniformity
    } else if (cv <= threshold) {
      // Linear interpolation: cv=0 => 1.0, cv=threshold => 0.7
      1.0 - (cv / threshold) * 0.3
    } else {
      // Exponential decay after threshold
      val excess = cv - threshold
      Math.max(0.0, 0.7 * Math.exp(-excess / threshold))
    }
  }
  
  /**
   * Tính điểm Memory Usage (0.0 - 1.0).
   * 
   * Peak memory cao cho thấy lời giải có nguy cơ OOM khi scale lên.
   * 
   * @return 1.0 nếu memory thấp, giảm dần khi memory tăng
   */
  def calculateMemoryScore(): Double = {
    val peakMemoryMB = listener.getPeakMemoryMB()
    val thresholdMB = config.thresholds.memoryMB
    
    if (peakMemoryMB == 0.0) {
      1.0
    } else {
      val ratio = peakMemoryMB / thresholdMB
      Math.max(0.0, 1.0 - ratio)
    }
  }
  
  /**
   * Tính điểm System Robustness (0.0 - 1.0).
   * 
   * Robustness đo khả năng hoàn thành job thành công dưới các điều kiện khó khăn:
   * - Không có task failure
   * - Xử lý được data skew
   * - Không bị OOM
   * - Hoàn thành trong thời gian cho phép
   */
  def calculateRobustnessScore(): Double = {
    val taskSuccessRate = calculateTaskSuccessRate()
    val completionScore = calculateCompletionScore()
    
    // Weighted average
    val w = config.robustnessWeights
    (
      taskSuccessRate * w.taskSuccess +
      completionScore * w.completion
    ) / (w.taskSuccess + w.completion)
  }
  
  /**
   * Tính tỷ lệ task thành công (0.0 - 1.0).
   * 
   * @return 1.0 nếu không có task failure, giảm dần theo số lượng failure
   */
  def calculateTaskSuccessRate(): Double = {
    val stats = listener.getTaskDurationStats()
    val totalTasks = stats.count + listener.getTaskFailureCount()
    
    if (totalTasks == 0) {
      1.0 // No tasks ran
    } else {
      stats.count.toDouble / totalTasks.toDouble
    }
  }
  
  /**
   * Tính điểm completion (1.0 nếu hoàn thành, 0.0 nếu timeout/error).
   * 
   * Trong trường hợp này, nếu listener đã thu thập được metrics
   * nghĩa là job đã complete, nên trả về 1.0.
   * 
   * Method này để dành cho future extension khi có timeout tracking.
   */
  def calculateCompletionScore(): Double = {
    if (listener.hasTaskFailures()) {
      // Có failure nhưng vẫn complete (có retry thành công)
      0.8
    } else {
      1.0
    }
  }
  
  /**
   * Phát hiện các vấn đề performance từ metrics.
   * 
   * @return Danh sách các issue được phát hiện
   */
  def detectIssues(): Seq[PerformanceIssue] = {
    val issues = scala.collection.mutable.ArrayBuffer[PerformanceIssue]()
    
    // Check shuffle cost
    if (calculateShuffleScore() < 0.5) {
      val shuffleMB = listener.getTotalShuffleMB()
      issues += PerformanceIssue(
        category = "Shuffle",
        severity = if (shuffleMB > config.thresholds.shuffleMB * 2) "HIGH" else "MEDIUM",
        message = f"High shuffle cost: ${shuffleMB}%.2f MB. Consider broadcast join or data salting.",
        metric = shuffleMB,
        threshold = config.thresholds.shuffleMB
      )
    }
    
    // Check spill
    if (calculateSpillScore() < 0.7) {
      val spillMB = listener.getTotalSpillMB()
      issues += PerformanceIssue(
        category = "Spill",
        severity = "HIGH",
        message = f"Data spilled to disk: ${spillMB}%.2f MB. Increase executor memory or optimize aggregations.",
        metric = spillMB,
        threshold = config.thresholds.spillMB
      )
    }
    
    // Check data skew
    val cv = listener.getTaskDurationCV()
    if (cv > config.thresholds.cvThreshold) {
      val stats = listener.getTaskDurationStats()
      issues += PerformanceIssue(
        category = "DataSkew",
        severity = if (cv > 1.0) "HIGH" else "MEDIUM",
        message = f"Data skew detected (CV=${cv}%.2f). Task duration: ${stats.min}ms - ${stats.max}ms. Consider repartitioning or salting.",
        metric = cv,
        threshold = config.thresholds.cvThreshold
      )
    }
    
    // Check memory pressure
    val memoryMB = listener.getPeakMemoryMB()
    if (memoryMB > config.thresholds.memoryMB * 0.9) {
      issues += PerformanceIssue(
        category = "Memory",
        severity = if (memoryMB > config.thresholds.memoryMB) "HIGH" else "MEDIUM",
        message = f"High memory usage: ${memoryMB}%.2f MB. Risk of OOM when scaling.",
        metric = memoryMB,
        threshold = config.thresholds.memoryMB
      )
    }
    
    // Check task failures
    if (listener.hasTaskFailures()) {
      val failureCount = listener.getTaskFailureCount()
      issues += PerformanceIssue(
        category = "Reliability",
        severity = "HIGH",
        message = f"$failureCount task(s) failed. Check error logs.",
        metric = failureCount.toDouble,
        threshold = 0.0
      )
    }
    
    issues.toSeq
  }
  
  /**
   * Tạo báo cáo phân tích chi tiết.
   */
  def generateReport(): MetricsAnalysisReport = {
    MetricsAnalysisReport(
      efficiencyScore = calculateEfficiencyScore(),
      shuffleScore = calculateShuffleScore(),
      spillScore = calculateSpillScore(),
      skewScore = calculateSkewScore(),
      memoryScore = calculateMemoryScore(),
      robustnessScore = calculateRobustnessScore(),
      taskSuccessRate = calculateTaskSuccessRate(),
      issues = detectIssues(),
      rawMetrics = listener.toMetricsMap()
    )
  }
  
  /**
   * In báo cáo ra console.
   */
  def printReport(): Unit = {
    val report = generateReport()
    
    println("=" * 70)
    println("METRICS ANALYSIS REPORT")
    println("=" * 70)
    
    println("\n[Resource Efficiency]")
    println(f"  Overall Efficiency : ${report.efficiencyScore * 100}%.1f%%")
    println(f"  - Shuffle Score    : ${report.shuffleScore * 100}%.1f%%")
    println(f"  - Spill Score      : ${report.spillScore * 100}%.1f%%")
    println(f"  - Skew Score       : ${report.skewScore * 100}%.1f%%")
    println(f"  - Memory Score     : ${report.memoryScore * 100}%.1f%%")
    
    println("\n[System Robustness]")
    println(f"  Robustness Score   : ${report.robustnessScore * 100}%.1f%%")
    println(f"  - Task Success Rate: ${report.taskSuccessRate * 100}%.1f%%")
    
    if (report.issues.nonEmpty) {
      println("\n[Performance Issues Detected]")
      report.issues.sortBy(_.severity).reverse.foreach { issue =>
        println(f"  [${issue.severity}] ${issue.category}: ${issue.message}")
      }
    } else {
      println("\n[Performance Issues Detected]")
      println("  ✓ No significant issues detected")
    }
    
    println("\n" + "=" * 70)
  }
}

/**
 * Cấu hình thresholds và weights cho MetricsAnalyzer.
 * 
 * @param thresholds      Các ngưỡng để đánh giá metrics
 * @param efficiencyWeights Trọng số cho các components của efficiency score
 * @param robustnessWeights Trọng số cho các components của robustness score
 */
case class MetricsAnalyzerConfig(
  thresholds: MetricsThresholds,
  efficiencyWeights: EfficiencyWeights,
  robustnessWeights: RobustnessWeights
)

/**
 * Các ngưỡng để đánh giá metrics.
 * 
 * @param shuffleMB    Ngưỡng shuffle data (MB) - vượt ngưỡng này bị penalty
 * @param spillMB      Ngưỡng spill data (MB) - spill là dấu hiệu nghiêm trọng
 * @param memoryMB     Ngưỡng peak memory (MB) - vượt quá có nguy cơ OOM
 * @param cvThreshold  Ngưỡng Coefficient of Variation - phát hiện data skew
 */
case class MetricsThresholds(
  shuffleMB: Double = 1000.0,      // 1GB
  spillMB: Double = 500.0,         // 500MB
  memoryMB: Double = 2000.0,       // 2GB
  cvThreshold: Double = 0.5        // CV > 0.5 là có skew
)

/**
 * Trọng số cho các component của Efficiency Score.
 */
case class EfficiencyWeights(
  shuffle: Double = 1.0,
  spill: Double = 1.5,    // Spill quan trọng hơn vì ảnh hưởng lớn
  skew: Double = 1.2,     // Skew quan trọng vì ảnh hưởng scalability
  memory: Double = 1.0
)

/**
 * Trọng số cho các component của Robustness Score.
 */
case class RobustnessWeights(
  taskSuccess: Double = 1.5,  // Task success rất quan trọng
  completion: Double = 1.0
)

/**
 * Mô tả một vấn đề performance được phát hiện.
 * 
 * @param category  Loại issue (Shuffle, Spill, DataSkew, Memory, Reliability)
 * @param severity  Mức độ nghiêm trọng (LOW, MEDIUM, HIGH)
 * @param message   Thông báo mô tả issue và đề xuất giải pháp
 * @param metric    Giá trị metric hiện tại
 * @param threshold Ngưỡng cho metric này
 */
case class PerformanceIssue(
  category: String,
  severity: String,
  message: String,
  metric: Double,
  threshold: Double
)

/**
 * Báo cáo phân tích metrics đầy đủ.
 */
case class MetricsAnalysisReport(
  efficiencyScore: Double,
  shuffleScore: Double,
  spillScore: Double,
  skewScore: Double,
  memoryScore: Double,
  robustnessScore: Double,
  taskSuccessRate: Double,
  issues: Seq[PerformanceIssue],
  rawMetrics: Map[String, Any]
) {
  /**
   * Điểm Track B tổng hợp (trung bình efficiency và robustness).
   */
  def overallTrackBScore: Double = (efficiencyScore + robustnessScore) / 2.0
}

/**
 * Companion object với default config và utilities.
 */
object MetricsAnalyzerConfig {
  
  /**
   * Cấu hình mặc định phù hợp với môi trường test giới hạn tài nguyên.
   */
  def default: MetricsAnalyzerConfig = MetricsAnalyzerConfig(
    thresholds = MetricsThresholds(),
    efficiencyWeights = EfficiencyWeights(),
    robustnessWeights = RobustnessWeights()
  )
  
  /**
   * Cấu hình strict hơn cho production environment.
   */
  def strict: MetricsAnalyzerConfig = MetricsAnalyzerConfig(
    thresholds = MetricsThresholds(
      shuffleMB = 500.0,
      spillMB = 200.0,
      memoryMB = 1500.0,
      cvThreshold = 0.3
    ),
    efficiencyWeights = EfficiencyWeights(
      shuffle = 1.0,
      spill = 2.0,
      skew = 1.5,
      memory = 1.2
    ),
    robustnessWeights = RobustnessWeights(
      taskSuccess = 2.0,
      completion = 1.0
    )
  )
  
  /**
   * Cấu hình relaxed cho development/testing.
   */
  def relaxed: MetricsAnalyzerConfig = MetricsAnalyzerConfig(
    thresholds = MetricsThresholds(
      shuffleMB = 2000.0,
      spillMB = 1000.0,
      memoryMB = 4000.0,
      cvThreshold = 1.0
    ),
    efficiencyWeights = EfficiencyWeights(),
    robustnessWeights = RobustnessWeights()
  )
}
