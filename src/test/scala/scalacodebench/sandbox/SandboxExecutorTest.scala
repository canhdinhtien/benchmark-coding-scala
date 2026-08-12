package scalacodebench.sandbox

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * Unit tests cho [[SandboxExecutor]] và [[DynamicCodeCompiler]].
 */
class SandboxExecutorTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private val spark: SparkSession = SparkSession.builder()
    .master("local[2]")
    .appName("SandboxExecutorTest")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  override def beforeAll(): Unit = {
    spark.sparkContext.setLogLevel("ERROR")
  }

  override def afterAll(): Unit = {
    spark.stop()
  }

  test("SandboxExecutor: executes valid DataFrame transformation successfully") {
    import spark.implicits._
    val executor = new SandboxExecutor(spark, SandboxConfig.default)

    val inputDF = Seq(("US", 100.0), ("IN", 200.0)).toDF("country", "amount")
    val groundTruthDF = Seq(("US", 100.0), ("IN", 200.0)).toDF("country", "amount")

    val result = executor.execute(inputDF, groundTruthDF, df => df)
    result.isLogicCorrect shouldBe true
    executor.shutdown()
  }

  test("SandboxExecutor: enforces timeout on long-running tasks") {
    import spark.implicits._
    val strictConfig = SandboxConfig(timeoutSeconds = 1, metricsConfig = scalacodebench.telemetry.MetricsAnalyzerConfig.default)
    val executor = new SandboxExecutor(spark, strictConfig)

    val inputDF = Seq(("US", 100.0)).toDF("country", "amount")
    val groundTruthDF = inputDF

    val sleepingLogic: org.apache.spark.sql.DataFrame => org.apache.spark.sql.DataFrame = df => {
      Thread.sleep(2500)
      df
    }

    val result = executor.execute(inputDF, groundTruthDF, sleepingLogic)
    result.isLogicCorrect shouldBe false
    result.errorMessage shouldBe defined
    result.errorMessage.get should include("timeout")
    executor.shutdown()
  }

  test("DynamicCodeCompiler & executeCodeString: compiles valid code string and passes evaluation") {
    import spark.implicits._
    val executor = new SandboxExecutor(spark, SandboxConfig.default)

    val inputDF = Seq(("US", 100.0), ("IN", 200.0)).toDF("country", "amount")
    val groundTruthDF = Seq(("IN", 200.0), ("US", 100.0)).toDF("country", "amount")

    val codeString =
      """
        |```scala
        |inputDF.orderBy("country")
        |```
      """.stripMargin

    val result = executor.executeCodeString(inputDF, groundTruthDF, codeString)
    result.isLogicCorrect shouldBe true
    executor.shutdown()
  }

  test("DynamicCodeCompiler: returns Failure on syntax error") {
    val invalidCode = "val x = invalid + syntax +++"
    val compiled = DynamicCodeCompiler.compile(invalidCode)
    compiled.isFailure shouldBe true
  }

  test("SandboxExecutor: executeRobustnessScenarios runs multiple scenarios") {
    import spark.implicits._
    val executor = new SandboxExecutor(spark, SandboxConfig.default)

    val df1 = Seq(("US", 10.0)).toDF("country", "amount")
    val df2 = Seq(("IN", 20.0)).toDF("country", "amount")

    val scenarios = Map(
      "clean" -> (df1, df1),
      "noisy" -> (df2, df2)
    )

    val results = executor.executeRobustnessScenarios(scenarios, df => df)
    results.size shouldBe 2
    results.values.forall(_.isLogicCorrect) shouldBe true

    val robustnessScore = executor.calculateRobustnessScore(results)
    robustnessScore shouldBe 1.0

    executor.shutdown()
  }
}
