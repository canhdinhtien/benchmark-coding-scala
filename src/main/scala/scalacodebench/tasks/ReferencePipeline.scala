package scalacodebench.tasks

import org.apache.spark.sql.{DataFrame, SparkSession}
import scalacodebench.generator.{DataSpecification, DatasetBuilder}
import scalacodebench.mutator.ScenarioDescriptions

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import scala.util.{Failure, Success, Try}

/**
 * Wrapper để chạy Reference Pipeline (Ground Truth) cho một [[LogicTemplate]].
 *
 * ReferencePipeline kết hợp [[LogicTemplate]] với [[DatasetBuilder]] để tạo ra
 * cặp (Input Dataset, Ground Truth) hoàn chỉnh cho một benchmark item.
 *
 * '''Vai trò trong quy trình benchmark:'''
 * {{{
 *   Step 4: DatasetBuilder  ->  Input DataFrame
 *   Step 5: ReferencePipeline.run(inputDF)  ->  Ground Truth DataFrame
 *   Step 6: Đóng gói thành BenchmarkItem
 * }}}
 *
 * ReferencePipeline đảm bảo:
 *  - Reference logic luôn chạy thành công (nếu fail → lỗi hệ thống, không phải bài toán)
 *  - Kết quả được cache để tránh tính lại nhiều lần
 *  - Metadata về kết quả được thu thập (row count, schema)
 *
 * '''Cách sử dụng:'''
 * {{{
 * val pipeline = ReferencePipeline(template)
 * val (inputDF, groundTruthDF) = pipeline.buildDatasetAndGroundTruth(spark)
 *
 * // Hoặc dùng input đã có sẵn
 * val groundTruthDF = pipeline.run(existingInputDF)
 * }}}
 *
 * @param template LogicTemplate định nghĩa reference logic và data spec
 *
 * @see [[LogicTemplate]] để biết cách định nghĩa template
 * @see [[DatasetBuilder]] để biết cách sinh dataset
 */
class ReferencePipeline(val template: LogicTemplate) {

  /**
   * Chạy reference logic trên input DataFrame và trả về Ground Truth.
   *
   * @param inputDF DataFrame đầu vào
   * @return Ground Truth DataFrame
   * @throws RuntimeException nếu reference pipeline thất bại
   */
  def run(inputDF: DataFrame): DataFrame = {
    Try(template.referenceLogic(inputDF)) match {
      case Success(result) =>
        result
      case Failure(e) =>
        throw new RuntimeException(
          s"[ReferencePipeline] Reference logic for template '${template.id}' failed. " +
          s"This is a benchmark configuration error, not a model error. " +
          s"Cause: ${e.getMessage}",
          e
        )
    }
  }

  /**
   * Sinh Input Dataset từ DataSpecification của template và chạy Reference Pipeline.
   *
   * Đây là bước trung tâm trong "Dataset Generation" + "Ground Truth Generation"
   * của quy trình xây dựng benchmark.
   *
   * @param spark     SparkSession
   * @param customSpec Nếu cung cấp, dùng spec này thay vì defaultDataSpec của template
   * @return Tuple (inputDF, groundTruthDF) đã được cache
   */
  def buildDatasetAndGroundTruth(
    spark: SparkSession,
    customSpec: Option[DataSpecification] = None
  ): (DataFrame, DataFrame) = {
    val spec    = customSpec.getOrElse(template.defaultDataSpec)
    val builder = new DatasetBuilder(spark)

    println(s"[ReferencePipeline] Building benchmark item for template: ${template.id}")
    println(s"[ReferencePipeline] Data spec: ${spec.name} (${spec.rowCount} rows, seed=${spec.randomSeed})")

    val inputDF = builder.build(spec)
    inputDF.cache()
    val inputCount = inputDF.count()
    println(s"[ReferencePipeline] Input dataset built: $inputCount rows")

    println(s"[ReferencePipeline] Running reference pipeline...")
    val groundTruthDF = run(inputDF)
    groundTruthDF.cache()
    val gtCount = groundTruthDF.count()
    println(s"[ReferencePipeline] Ground truth built: $gtCount rows, schema: ${groundTruthDF.schema.simpleString}")

    (inputDF, groundTruthDF)
  }

  /**
   * Sinh Ground Truth cho nhiều seeds khác nhau.
   * Dùng để tạo nhiều test cases từ cùng một template.
   *
   * @param spark  SparkSession
   * @param seeds  Danh sách random seeds
   * @return List các tuple (seed, inputDF, groundTruthDF)
   */
  def buildMultipleSeeds(
    spark: SparkSession,
    seeds: List[Long]
  ): List[(Long, DataFrame, DataFrame)] = {
    seeds.map { seed =>
      println(s"\n[ReferencePipeline] Building for seed=$seed...")
      val spec = template.defaultDataSpec.withSeed(seed)
      val (inputDF, gtDF) = buildDatasetAndGroundTruth(spark, Some(spec))
      (seed, inputDF, gtDF)
    }
  }

  /**
   * Sinh Ground Truth cho tất cả robustness scenarios của template.
   * Dùng để tạo test cases cho Track B - System Robustness.
   *
   * @param spark SparkSession
   * @return Map từ scenario name -> (inputDF, groundTruthDF)
   */
  def buildRobustnessDatasets(
    spark: SparkSession
  ): Map[String, (DataFrame, DataFrame)] = {
    if (template.robustnessScenarios.isEmpty) {
      println(s"[ReferencePipeline] No robustness scenarios defined for ${template.id}")
      return Map.empty
    }

    template.robustnessScenarios.map { scenario =>
      println(s"\n[ReferencePipeline] Building robustness scenario: ${scenario.name}")
      println(s"  Description: ${scenario.description}")

      val modifiedSpec = scenario.dataModifier(template.defaultDataSpec)
      val (inputDF, gtDF) = buildDatasetAndGroundTruth(spark, Some(modifiedSpec))
      scenario.name -> (inputDF, gtDF)
    }.toMap
  }

  /**
   * Lưu Input Dataset và Ground Truth ra file.
   *
   * @param spark     SparkSession
   * @param outputDir Thư mục root để lưu output
   * @param format    Định dạng file ("parquet", "csv", "json")
   */
  def saveToFiles(
    spark: SparkSession,
    outputDir: String,
    format: String = "csv"
  ): Unit = {
    val (inputDF, groundTruthDF) = buildDatasetAndGroundTruth(spark)

    val itemDir = Paths.get(outputDir, template.id)
    Files.createDirectories(itemDir)

    val inputPath = itemDir.resolve("input")
    val gtPath    = itemDir.resolve("ground_truth")
    Files.createDirectories(inputPath)
    Files.createDirectories(gtPath)

    val inputCsv = inputPath.resolve("data.csv")
    val gtCsv    = gtPath.resolve("data.csv")
    DatasetBuilder.writeDataFrameAsCsv(inputDF, inputCsv.toString)
    DatasetBuilder.writeDataFrameAsCsv(groundTruthDF, gtCsv.toString)
    println(s"[ReferencePipeline] Input saved to: $inputCsv")
    println(s"[ReferencePipeline] Ground truth saved to: $gtCsv")

    writeTextFile(itemDir.resolve("problem_statement.txt"), template.taskDescription)
    writeTextFile(itemDir.resolve("scenario_description.txt"), ScenarioDescriptions.forTemplate(template))
    writeTextFile(itemDir.resolve("data_specification.json"), buildDataSpecificationJson(template.defaultDataSpec))

    val metadataPath = itemDir.resolve("metadata.json")
    saveMetadata(inputDF, groundTruthDF, metadataPath.toString)
  }

  /**
   * Lưu metadata về dataset ra file JSON.
   */
  private def saveMetadata(
    inputDF: DataFrame,
    groundTruthDF: DataFrame,
    metadataPath: String
  ): Unit = {
    val metadata = s"""{
       |  "template_id": "${template.id}",
       |  "template_name": "${template.name}",
       |  "difficulty": "${template.difficulty}",
       |  "template_type": "${template.templateType}",
       |  "input_row_count": ${inputDF.count()},
       |  "ground_truth_row_count": ${groundTruthDF.count()},
       |  "input_schema": "${escapeJson(inputDF.schema.simpleString)}",
       |  "ground_truth_schema": "${escapeJson(groundTruthDF.schema.simpleString)}",
       |  "data_spec_name": "${escapeJson(template.defaultDataSpec.name)}",
       |  "random_seed": ${template.defaultDataSpec.randomSeed},
       |  "has_skew": ${template.defaultDataSpec.hasSkew},
       |  "has_late_events": ${template.defaultDataSpec.hasLateEvents},
       |  "has_null_heavy": ${template.defaultDataSpec.hasNullHeavy},
       |  "required_skills": ${template.requiredSkills.map(s => s"""${escapeJson(s)}""").mkString("[", ", ", "]")},
       |  "technical_constraints": ${template.technicalConstraints.map(s => s"""${escapeJson(s)}""").mkString("[", ", ", "]")}
       |}""".stripMargin

    Files.write(Paths.get(metadataPath), metadata.getBytes(StandardCharsets.UTF_8))
    println(s"[ReferencePipeline] Metadata saved to: $metadataPath")
  }

  private def buildDataSpecificationJson(spec: DataSpecification): String = {
    val fieldsJson = spec.fields.map { f =>
      s"""{"name":"${escapeJson(f.name)}","type":"${escapeJson(f.dataType)}","nullable":${f.nullable},"distribution":"${escapeJson(f.describeDistribution)}"}"""
    }.mkString("[", ",", "]")

    s"""{
       |  "name": "${escapeJson(spec.name)}",
       |  "description": "${escapeJson(spec.description)}",
       |  "rowCount": ${spec.rowCount},
       |  "randomSeed": ${spec.randomSeed},
       |  "fields": $fieldsJson,
       |  "phenomena": {
       |    "skewFactor": ${spec.phenomena.skewFactor},
       |    "lateEventRate": ${spec.phenomena.lateEventRate},
       |    "nullRate": ${spec.phenomena.nullRate},
       |    "outOfOrderEvents": ${spec.phenomena.outOfOrderEvents}
       |  }
       |}""".stripMargin
  }

  private def writeTextFile(path: Path, content: String): Unit = {
    val parent = path.getParent
    if (parent != null && !Files.exists(parent)) Files.createDirectories(parent)
    Files.write(path, content.getBytes(StandardCharsets.UTF_8))
  }

  private def escapeJson(value: String): String =
    value.replace("\\", "\\\\").replace("\"", "\\\"")
}

/**
 * Companion object với factory methods tiện lợi.
 */
object ReferencePipeline {

  /**
   * Tạo ReferencePipeline từ template ID.
   *
   * @param templateId ID của template trong [[LogicTemplateRegistry]]
   * @return ReferencePipeline nếu tìm thấy template
   * @throws IllegalArgumentException nếu template ID không tồn tại
   */
  def fromId(templateId: String): ReferencePipeline = {
    LogicTemplateRegistry.find(templateId) match {
      case Some(template) => new ReferencePipeline(template)
      case None =>
        throw new IllegalArgumentException(
          s"Template '$templateId' not found. " +
          s"Available templates: ${LogicTemplateRegistry.byId.keys.mkString(", ")}"
        )
    }
  }

  /**
   * Xây dựng tất cả benchmark items cho toàn bộ registry.
   * Dùng trong bước "Benchmark Packaging" của quy trình.
   *
   * @param spark     SparkSession
   * @param outputDir Thư mục gốc để lưu tất cả benchmark items
   */
  def buildAllBenchmarkItems(
    spark: SparkSession,
    outputDir: String
  ): Unit = {
    println(s"[ReferencePipeline] Building all benchmark items...")
    println(s"[ReferencePipeline] Output directory: $outputDir")
    println(s"[ReferencePipeline] Templates: ${LogicTemplateRegistry.all.size}")

    LogicTemplateRegistry.all.foreach { template =>
      println(s"\n${"=" * 60}")
      println(s"[ReferencePipeline] Processing template: ${template.id}")
      println("=" * 60)

      Try {
        val pipeline = new ReferencePipeline(template)
        pipeline.saveToFiles(spark, outputDir)
      } match {
        case Success(_) =>
          println(s"[ReferencePipeline] ✓ ${template.id} completed successfully")
        case Failure(e) =>
          println(s"[ReferencePipeline] ✗ ${template.id} failed: ${e.getMessage}")
      }
    }

    println(s"\n[ReferencePipeline] Done. All items saved to $outputDir")
  }
}
