package scalacodebench.tasks

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class ReferencePipelineSpec extends AnyFunSuite {

  private val spark: SparkSession = SparkSession.builder()
    .master("local[1]")
    .appName("ReferencePipelineSpec")
    .config("spark.ui.enabled", "false")
    .getOrCreate()

  def tearDown(): Unit = {
    spark.stop()
  }

  test("saveToFiles writes benchmark artifacts to disk") {
    val template = StatefulAggregationTemplate()
    val pipeline = new ReferencePipeline(template)
    val tempDir = Files.createTempDirectory("scalacodebench-pipeline")

    try {
      pipeline.saveToFiles(spark, tempDir.toString)

      val itemDir = tempDir.resolve(template.id)
      assert(Files.exists(itemDir.resolve("problem_statement.txt")))
      assert(Files.exists(itemDir.resolve("scenario_description.txt")))
      assert(Files.exists(itemDir.resolve("data_specification.json")))
      assert(Files.exists(itemDir.resolve("metadata.json")))
      assert(Files.exists(itemDir.resolve("input").resolve("data.csv")))
      assert(Files.exists(itemDir.resolve("ground_truth").resolve("data.csv")))

      val metadata = new String(Files.readAllBytes(itemDir.resolve("metadata.json")), StandardCharsets.UTF_8)
      assert(metadata.contains(""""template_id""""))
      assert(metadata.contains(template.id))
    } finally {
      deleteRecursively(tempDir)
    }
  }

  private def deleteRecursively(path: Path): Unit = {
    if (Files.exists(path)) {
      scala.util.Try {
        Files.walk(path).sorted(java.util.Comparator.reverseOrder()).forEach { p =>
          scala.util.Try(Files.deleteIfExists(p))
        }
      }
    }
  }
}
