package scalacodebench.telemetry

import org.apache.spark.scheduler._
import org.apache.spark.executor.TaskMetrics

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.util.Success

/**
 * Spark Listener thu thập các chỉ số vận hành (telemetry) trong quá trình thực thi.
 * 
 * TelemetryListener được attach vào SparkContext để lắng nghe các sự kiện như:
 * - Task bắt đầu/kết thúc
 * - Job bắt đầu/kết thúc
 * - Stage bắt đầu/kết thúc
 * 
 * Từ các sự kiện này, listener thu thập:
 * - '''Shuffle metrics:''' Dữ liệu read/write giữa các executor (phát hiện chi phí mạng cao)
 * - '''Spill metrics:''' Dữ liệu spill ra disk khi memory không đủ (phát hiện memory pressure)
 * - '''Task duration:''' Thời gian thực thi của từng task (phát hiện data skew qua variance)
 * - '''Memory metrics:''' Peak memory usage, GC time
 * 
 * '''Cách sử dụng:'''
 * {{{
 * val listener = new TelemetryListener()
 * spark.sparkContext.addSparkListener(listener)
 * 
 * // Chạy Spark job
 * df.count()
 * 
 * // Thu thập metrics
 * spark.sparkContext.removeSparkListener(listener)
 * val shuffleBytes = listener.totalShuffleRead + listener.totalShuffleWrite
 * val spillBytes = listener.totalMemorySpill + listener.totalDiskSpill
 * val variance = listener.getTaskDurationVariance()
 * }}}
 * 
 * @see [[org.apache.spark.scheduler.SparkListener]] để biết về Spark event system
 * @see [[scalacodebench.telemetry.MetricsAnalyzer]] để phân tích và chấm điểm từ metrics
 */
class TelemetryListener extends SparkListener {
  
  // Shuffle metrics (bytes)
  var totalShuffleRead: Long = 0L
  var totalShuffleWrite: Long = 0L
  
  // Spill metrics (bytes)
  var totalMemorySpill: Long = 0L
  var totalDiskSpill: Long = 0L
  
  // Memory metrics (bytes)
  var peakExecutionMemory: Long = 0L
  var totalGCTime: Long = 0L
  
  // Task duration tracking (milliseconds)
  private val taskDurations = ArrayBuffer[Long]()
  
  // Job timing
  private val jobStartTimes = mutable.Map[Int, Long]()
  private val jobEndTimes = mutable.Map[Int, Long]()
  
  // Stage timing
  private val stageStartTimes = mutable.Map[Int, Long]()
  private val stageEndTimes = mutable.Map[Int, Long]()
  
  // Task failure tracking
  private var taskFailureCount: Int = 0
  private val taskErrors = ArrayBuffer[String]()
  
  /**
   * Callback khi một Job bắt đầu.
   */
  override def onJobStart(jobStart: SparkListenerJobStart): Unit = {
    jobStartTimes(jobStart.jobId) = jobStart.time
  }
  
  /**
   * Callback khi một Job kết thúc.
   */
  override def onJobEnd(jobEnd: SparkListenerJobEnd): Unit = {
    jobEndTimes(jobEnd.jobId) = jobEnd.time
  }
  
  /**
   * Callback khi một Stage bắt đầu.
   */
  override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
    val stageInfo = stageCompleted.stageInfo
    stageEndTimes(stageInfo.stageId) = stageInfo.completionTime.getOrElse(System.currentTimeMillis())
  }
  
  /**
   * Callback khi một Task kết thúc thành công.
   * Đây là nơi chính để thu thập metrics từ TaskMetrics.
   */
  override def onTaskEnd(taskEnd: SparkListenerTaskEnd): Unit = {
    val metrics: TaskMetrics = taskEnd.taskMetrics
    
    if (metrics != null) {
      // Shuffle metrics
      val shuffleRead = metrics.shuffleReadMetrics
      totalShuffleRead += shuffleRead.totalBytesRead
      
      val shuffleWrite = metrics.shuffleWriteMetrics
      totalShuffleWrite += shuffleWrite.bytesWritten
      
      // Spill metrics
      totalMemorySpill += metrics.memoryBytesSpilled
      totalDiskSpill += metrics.diskBytesSpilled
      
      // Memory metrics
      peakExecutionMemory = Math.max(peakExecutionMemory, metrics.peakExecutionMemory)
      totalGCTime += metrics.jvmGCTime
      
      // Task duration (for variance calculation)
      val duration = metrics.executorRunTime
      taskDurations += duration
    }
    
    // Track task failures
    if (taskEnd.reason != Success) {
      taskFailureCount += 1
      taskErrors += taskEnd.reason.toString
    }
  }
  
  /**
   * Tính tổng thời gian thực thi của tất cả các job (ms).
   */
  def getExecutionTime(): Long = {
    if (jobStartTimes.isEmpty || jobEndTimes.isEmpty) {
      return 0L
    }
    
    val minStart = jobStartTimes.values.min
    val maxEnd = jobEndTimes.values.max
    maxEnd - minStart
  }
  
  /**
   * Tính phương sai (variance) của thời gian thực thi các task.
   * 
   * Phương sai cao cho thấy một số task chạy lâu hơn nhiều so với các task khác,
   * đây thường là dấu hiệu của Data Skew hoặc phân phối tải không đồng đều.
   * 
   * @return Phương sai thời gian thực thi (ms²)
   */
  def getTaskDurationVariance(): Double = {
    if (taskDurations.isEmpty) {
      return 0.0
    }
    
    if (taskDurations.size == 1) {
      return 0.0
    }
    
    val mean = taskDurations.sum.toDouble / taskDurations.size
    val squaredDiffs = taskDurations.map(d => {
      val diff = d - mean
      diff * diff
    })
    
    squaredDiffs.sum / taskDurations.size
  }
  
  /**
   * Tính độ lệch chuẩn (standard deviation) của thời gian thực thi các task.
   * 
   * @return Độ lệch chuẩn thời gian thực thi (ms)
   */
  def getTaskDurationStdDev(): Double = {
    Math.sqrt(getTaskDurationVariance())
  }
  
  /**
   * Tính coefficient of variation (CV) của task duration.
   * CV = stddev / mean, là một measure chuẩn hóa của sự biến thiên.
   * 
   * CV cao (>0.5) cho thấy data skew nghiêm trọng.
   * 
   * @return Coefficient of variation (0.0 đến +∞)
   */
  def getTaskDurationCV(): Double = {
    if (taskDurations.isEmpty) return 0.0
    
    val mean = taskDurations.sum.toDouble / taskDurations.size
    if (mean == 0.0) return 0.0
    
    getTaskDurationStdDev() / mean
  }
  
  /**
   * Lấy task duration ngắn nhất, dài nhất, trung bình.
   */
  def getTaskDurationStats(): TaskDurationStats = {
    if (taskDurations.isEmpty) {
      TaskDurationStats(0, 0, 0.0, 0)
    } else {
      TaskDurationStats(
        min = taskDurations.min,
        max = taskDurations.max,
        mean = taskDurations.sum.toDouble / taskDurations.size,
        count = taskDurations.size
      )
    }
  }
  
  /**
   * Tính tổng dữ liệu shuffle (read + write) theo MB.
   */
  def getTotalShuffleMB(): Double = {
    (totalShuffleRead + totalShuffleWrite) / 1024.0 / 1024.0
  }
  
  /**
   * Tính tổng dữ liệu spill (memory + disk) theo MB.
   */
  def getTotalSpillMB(): Double = {
    (totalMemorySpill + totalDiskSpill) / 1024.0 / 1024.0
  }
  
  /**
   * Tính peak memory usage theo MB.
   */
  def getPeakMemoryMB(): Double = {
    peakExecutionMemory / 1024.0 / 1024.0
  }
  
  /**
   * Kiểm tra có task failure không.
   */
  def hasTaskFailures(): Boolean = taskFailureCount > 0
  
  /**
   * Lấy số lượng task failed.
   */
  def getTaskFailureCount(): Int = taskFailureCount
  
  /**
   * Lấy danh sách error messages từ failed tasks.
   */
  def getTaskErrors(): Seq[String] = taskErrors.toSeq
  
  /**
   * Reset tất cả metrics về 0.
   * Hữu ích khi muốn đo metrics cho một job cụ thể.
   */
  def reset(): Unit = {
    totalShuffleRead = 0L
    totalShuffleWrite = 0L
    totalMemorySpill = 0L
    totalDiskSpill = 0L
    peakExecutionMemory = 0L
    totalGCTime = 0L
    taskDurations.clear()
    jobStartTimes.clear()
    jobEndTimes.clear()
    stageStartTimes.clear()
    stageEndTimes.clear()
    taskFailureCount = 0
    taskErrors.clear()
  }
  
  /**
   * In summary report ra console.
   */
  def printSummary(): Unit = {
    println("=" * 70)
    println("TELEMETRY SUMMARY")
    println("=" * 70)
    println(f"Execution Time       : ${getExecutionTime()} ms")
    println(f"Total Shuffle        : ${getTotalShuffleMB()}%.2f MB")
    println(f"  - Read             : ${totalShuffleRead / 1024.0 / 1024.0}%.2f MB")
    println(f"  - Write            : ${totalShuffleWrite / 1024.0 / 1024.0}%.2f MB")
    println(f"Total Spill          : ${getTotalSpillMB()}%.2f MB")
    println(f"  - Memory Spill     : ${totalMemorySpill / 1024.0 / 1024.0}%.2f MB")
    println(f"  - Disk Spill       : ${totalDiskSpill / 1024.0 / 1024.0}%.2f MB")
    println(f"Peak Memory          : ${getPeakMemoryMB()}%.2f MB")
    println(f"Total GC Time        : ${totalGCTime} ms")
    
    val stats = getTaskDurationStats()
    println(f"\nTask Duration Stats  :")
    println(f"  - Count            : ${stats.count}")
    println(f"  - Min              : ${stats.min} ms")
    println(f"  - Max              : ${stats.max} ms")
    println(f"  - Mean             : ${stats.mean}%.2f ms")
    println(f"  - Std Dev          : ${getTaskDurationStdDev()}%.2f ms")
    println(f"  - Variance         : ${getTaskDurationVariance()}%.2f ms²")
    println(f"  - CV               : ${getTaskDurationCV()}%.3f")
    
    if (hasTaskFailures()) {
      println(f"\nTask Failures        : $taskFailureCount")
      taskErrors.take(5).foreach(err => println(f"  - $err"))
      if (taskErrors.size > 5) {
        println(f"  ... and ${taskErrors.size - 5} more errors")
      }
    }
    
    println("=" * 70)
  }
  
  /**
   * Export metrics dưới dạng Map để dễ serialize.
   */
  def toMetricsMap(): Map[String, Any] = {
    val stats = getTaskDurationStats()
    Map(
      "executionTimeMs" -> getExecutionTime(),
      "shuffleReadBytes" -> totalShuffleRead,
      "shuffleWriteBytes" -> totalShuffleWrite,
      "memorySpillBytes" -> totalMemorySpill,
      "diskSpillBytes" -> totalDiskSpill,
      "peakExecutionMemory" -> peakExecutionMemory,
      "totalGCTime" -> totalGCTime,
      "taskDurationMin" -> stats.min,
      "taskDurationMax" -> stats.max,
      "taskDurationMean" -> stats.mean,
      "taskDurationStdDev" -> getTaskDurationStdDev(),
      "taskDurationVariance" -> getTaskDurationVariance(),
      "taskDurationCV" -> getTaskDurationCV(),
      "taskCount" -> stats.count,
      "taskFailureCount" -> taskFailureCount,
      "hasTaskFailures" -> hasTaskFailures()
    )
  }
}

/**
 * Case class để lưu thống kê về task duration.
 * 
 * @param min   Task ngắn nhất (ms)
 * @param max   Task dài nhất (ms)
 * @param mean  Thời gian trung bình (ms)
 * @param count Tổng số task
 */
case class TaskDurationStats(
  min: Long,
  max: Long,
  mean: Double,
  count: Int
) {
  /**
   * Tính ratio giữa task dài nhất và ngắn nhất.
   * Ratio cao (>3) cho thấy data skew.
   */
  def skewRatio: Double = {
    if (min == 0) Double.PositiveInfinity
    else max.toDouble / min.toDouble
  }
}

/**
 * Companion object với các utility methods.
 */
object TelemetryListener {
  
  /**
   * Tạo và attach listener vào SparkSession, chạy code block, sau đó detach và trả về metrics.
   * 
   * '''Example:'''
   * {{{
   * val metrics = TelemetryListener.measure(spark) {
   *   df.groupBy("country").count().collect()
   * }
   * println(s"Shuffle: ${metrics.getTotalShuffleMB()} MB")
   * }}}
   */
  def measure[T](spark: org.apache.spark.sql.SparkSession)(block: => T): (T, TelemetryListener) = {
    val listener = new TelemetryListener()
    spark.sparkContext.addSparkListener(listener)
    
    try {
      val result = block
      Thread.sleep(200) // Đợi metrics được flush
      (result, listener)
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }
  }
}
