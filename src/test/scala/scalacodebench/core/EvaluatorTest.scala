package scalacodebench.core

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.BeforeAndAfterAll

/**
 * Unit tests cho [[BenchmarkEvaluator]].
 *
 * Kiểm tra các trường hợp:
 *  - Correct solution → Track A PASS
 *  - Wrong data → Track A FAIL
 *  - Schema mismatch → Track A FAIL
 *  - Row count mismatch → Track A FAIL
 *  - Runtime error → FAIL với error message
 *  - compareDataFrames tính đúng trong mọi trường hợp
 */
class EvaluatorTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private val spark: SparkSession = SparkSession.builder()
    .master("local[2]")
    .appName("EvaluatorTest")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def beforeAll(): Unit = {
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    spark.stop()
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Track A: Correctness
  // ─────────────────────────────────────────────────────────────────────────

  test("evaluate: correct solution should PASS with isLogicCorrect = true") {
    import spark.implicits._

    val inputDF = Seq(
      ("US", 100.0), ("IN", 200.0), ("US", 50.0), ("IN", 75.0)
    ).toDF("country", "amount")

    val referenceLogic: org.apache.spark.sql.DataFrame => org.apache.spark.sql.DataFrame = df =>
      df.groupBy("country")
        .agg(sum("amount").as("total"))
        .orderBy("country")

    val groundTruthDF = referenceLogic(inputDF)

    val result = BenchmarkEvaluator.evaluate(
      spark       = spark,
      inputDF     = inputDF,
      referenceDF = groundTruthDF,
      modelLogic  = referenceLogic  // Same logic → should pass
    )

    result.isLogicCorrect shouldBe true
    result.errorMessage   shouldBe None
    result.logicScore     shouldBe 1.0
  }

  test("evaluate: wrong aggregation logic should FAIL") {
    import spark.implicits._

    val inputDF = Seq(
      ("US", 100.0), ("IN", 200.0), ("US", 50.0)
    ).toDF("country", "amount")

    val referenceLogic: org.apache.spark.sql.DataFrame => org.apache.spark.sql.DataFrame = df =>
      df.groupBy("country").agg(sum("amount").as("total")).orderBy("country")

    val wrongLogic: org.apache.spark.sql.DataFrame => org.apache.spark.sql.DataFrame = df =>
      df.groupBy("country").agg(count("*").as("total")).orderBy("country")  // count instead of sum

    val groundTruthDF = referenceLogic(inputDF)

    val result = BenchmarkEvaluator.evaluate(
      spark       = spark,
      inputDF     = inputDF,
      referenceDF = groundTruthDF,
      modelLogic  = wrongLogic
    )

    result.isLogicCorrect shouldBe false
    result.errorMessage   shouldBe defined
    result.logicScore     shouldBe 0.0
  }

  test("evaluate: runtime exception in model logic should FAIL gracefully") {
    import spark.implicits._

    val inputDF = Seq(("US", 1.0), ("IN", 2.0)).toDF("country", "amount")

    val bugglyLogic: org.apache.spark.sql.DataFrame => org.apache.spark.sql.DataFrame = _ =>
      throw new RuntimeException("Intentional test error")

    val groundTruthDF = inputDF

    val result = BenchmarkEvaluator.evaluate(
      spark       = spark,
      inputDF     = inputDF,
      referenceDF = groundTruthDF,
      modelLogic  = bugglyLogic
    )

    result.isLogicCorrect shouldBe false
    result.errorMessage   shouldBe defined
    result.errorMessage.get should include("Intentional test error")
  }

  // ─────────────────────────────────────────────────────────────────────────
  // compareDataFrames
  // ─────────────────────────────────────────────────────────────────────────

  test("compareDataFrames: identical DataFrames should be equal") {
    import spark.implicits._

    val df1 = Seq(("US", 100.0), ("IN", 200.0)).toDF("country", "total")
    val df2 = Seq(("US", 100.0), ("IN", 200.0)).toDF("country", "total")

    val (isEqual, msg) = BenchmarkEvaluator.compareDataFrames(df1, df2)
    isEqual shouldBe true
    msg     shouldBe None
  }

  test("compareDataFrames: different column names should fail with schema error") {
    import spark.implicits._

    val expected = Seq(("US", 100.0)).toDF("country", "total_amount")
    val actual   = Seq(("US", 100.0)).toDF("country", "sum_amount")   // different column name

    val (isEqual, msg) = BenchmarkEvaluator.compareDataFrames(expected, actual)
    isEqual shouldBe false
    msg     shouldBe defined
    msg.get should include("Schema mismatch")
  }

  test("compareDataFrames: different row count should fail") {
    import spark.implicits._

    val expected = Seq(("US", 100.0), ("IN", 200.0)).toDF("country", "total")
    val actual   = Seq(("US", 100.0)).toDF("country", "total")  // missing IN row

    val (isEqual, msg) = BenchmarkEvaluator.compareDataFrames(expected, actual)
    isEqual shouldBe false
    msg     shouldBe defined
    msg.get should include("Row count mismatch")
  }

  test("compareDataFrames: same count but different data should fail") {
    import spark.implicits._

    val expected = Seq(("US", 100.0), ("IN", 200.0)).toDF("country", "total")
    val actual   = Seq(("US", 999.0), ("IN", 200.0)).toDF("country", "total")  // wrong total for US

    val (isEqual, msg) = BenchmarkEvaluator.compareDataFrames(expected, actual)
    isEqual shouldBe false
    msg     shouldBe defined
    msg.get should include("Data mismatch")
  }

  test("compareDataFrames: column order in result should not matter") {
    import spark.implicits._

    val expected = Seq(("US", 100L)).toDF("country", "count")
    val actual   = Seq((100L, "US")).toDF("count", "country")  // reversed column order

    val (isEqual, _) = BenchmarkEvaluator.compareDataFrames(expected, actual)
    isEqual shouldBe true
  }

  test("compareDataFrames: row order should not matter") {
    import spark.implicits._

    val expected = Seq(("US", 100.0), ("IN", 200.0)).toDF("country", "total")
    val actual   = Seq(("IN", 200.0), ("US", 100.0)).toDF("country", "total")  // different order

    val (isEqual, _) = BenchmarkEvaluator.compareDataFrames(expected, actual)
    isEqual shouldBe true
  }

  // ─────────────────────────────────────────────────────────────────────────
  // EvaluationResult scoring
  // ─────────────────────────────────────────────────────────────────────────

  test("EvaluationResult.logicScore: 1.0 when correct, 0.0 when incorrect") {
    val passing = EvaluationResult(
      isLogicCorrect = true, errorMessage = None,
      executionTimeMs = 100, shuffleReadBytes = 0, shuffleWriteBytes = 0,
      spillBytes = 0, taskDurationVariance = 0.0
    )
    val failing = EvaluationResult(
      isLogicCorrect = false, errorMessage = Some("fail"),
      executionTimeMs = 100, shuffleReadBytes = 0, shuffleWriteBytes = 0,
      spillBytes = 0, taskDurationVariance = 0.0
    )
    passing.logicScore shouldBe 1.0
    failing.logicScore shouldBe 0.0
  }

  test("EvaluationResult.engineeringScore: 0.0 when logic fails") {
    val failing = EvaluationResult(
      isLogicCorrect = false, errorMessage = Some("error"),
      executionTimeMs = 100, shuffleReadBytes = 1024 * 1024 * 500L,
      shuffleWriteBytes = 0, spillBytes = 0, taskDurationVariance = 0.0
    )
    failing.engineeringScore shouldBe 0.0
  }

  test("EvaluationResult.overallScore: weighted average of logic and engineering") {
    val perfect = EvaluationResult(
      isLogicCorrect = true, errorMessage = None,
      executionTimeMs = 100, shuffleReadBytes = 0, shuffleWriteBytes = 0,
      spillBytes = 0, taskDurationVariance = 0.0,
      robustnessScore = 1.0
    )
    // Logic = 1.0, Engineering = (1.0 + 1.0)/2 = 1.0
    // Overall = 0.6 * 1.0 + 0.4 * 1.0 = 1.0
    perfect.overallScore shouldBe 1.0 +- 0.001
  }

  test("EvaluationResult factory: compilationFailed has isLogicCorrect = false") {
    val r = EvaluationResult.compilationFailed("Compile error: missing semicolon")
    r.isLogicCorrect    shouldBe false
    r.compilationSuccess shouldBe false
    r.errorMessage       shouldBe defined
    r.robustnessScore    shouldBe 0.0
  }

  test("EvaluationResult factory: timeout has executionTimeMs set correctly") {
    val r = EvaluationResult.timeout(300000L)
    r.isLogicCorrect  shouldBe false
    r.executionTimeMs shouldBe 300000L
    r.errorMessage    shouldBe defined
    r.errorMessage.get should include("timeout")
  }

  test("compareDataFrames: double values with floating point micro-differences pass") {
    import spark.implicits._

    val expected = Seq(("US", 100.00001), ("IN", 200.00004)).toDF("country", "total")
    val actual   = Seq(("US", 100.00003), ("IN", 200.00002)).toDF("country", "total")

    val (isEqual, _) = BenchmarkEvaluator.compareDataFrames(expected, actual)
    isEqual shouldBe true
  }

  test("EvaluationResult.saveJsonReport writes valid JSON report to disk") {
    val result = EvaluationResult(
      isLogicCorrect = true, errorMessage = None,
      executionTimeMs = 500, shuffleReadBytes = 1000, shuffleWriteBytes = 1000,
      spillBytes = 0, taskDurationVariance = 1.2
    )

    val tempFile = java.io.File.createTempFile("eval_result_test", ".json")
    tempFile.deleteOnExit()

    result.saveJsonReport(tempFile.getAbsolutePath)
    tempFile.exists() shouldBe true
    tempFile.length() should be > 0L
    result.summaryString should include("PASS")
  }
}
