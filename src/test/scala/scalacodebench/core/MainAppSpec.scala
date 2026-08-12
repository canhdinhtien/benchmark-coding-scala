package scalacodebench.core

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class MainAppSpec extends AnyFunSuite {

  private val spark: SparkSession = SparkSession.builder()
    .master("local[1]")
    .appName("MainAppSpec")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  def tearDown(): Unit = {
    spark.stop()
  }

  test("writeDataFrameAsCsv writes a header and rows to disk") {
    val df = spark.createDataFrame(
      Seq(("US", 100.0), ("IN", 40.0))
    ).toDF("country", "amount")

    val tempDir = Files.createTempDirectory("scalacodebench-test")
    val outputPath = tempDir.resolve("dataset.csv")

    try {
      MainApp.writeDataFrameAsCsv(df, outputPath.toString)

      assert(Files.exists(outputPath))
      val content = new String(Files.readAllBytes(outputPath), StandardCharsets.UTF_8)
      assert(content.contains("country,amount"))
      assert(content.contains("US,100.0"))
      assert(content.contains("IN,40.0"))
    } finally {
      Files.deleteIfExists(outputPath)
      Files.deleteIfExists(tempDir)
    }
  }
}
