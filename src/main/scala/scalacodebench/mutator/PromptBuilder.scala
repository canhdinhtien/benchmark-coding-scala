package scalacodebench.mutator

import scalacodebench.generator.DataSpecification
import scalacodebench.tasks.LogicTemplate

/**
 * Xây dựng prompt để gửi cho LLM sinh code Scala/Spark.
 *
 * PromptBuilder tạo ra các prompt có cấu trúc rõ ràng gồm:
 *  1. '''System context:''' Mô tả vai trò và yêu cầu định dạng output
 *  2. '''Problem statement:''' Yêu cầu nghiệp vụ cụ thể (sau Scenario Mutation)
 *  3. '''Data description:''' Mô tả schema và đặc tính dữ liệu đầu vào
 *  4. '''Technical constraints:''' Các ràng buộc kỹ thuật (Track B)
 *  5. '''Code template:''' Khung code mà LLM cần điền vào
 *
 * '''Chiến lược prompt:'''
 *  - Yêu cầu output chỉ là code Scala thuần, không có giải thích
 *  - Cung cấp đủ context về DataFrame schema để LLM dùng đúng tên cột
 *  - Không tiết lộ ground truth hay reference solution
 *  - Chỉ hỏi về bài toán nghiệp vụ, không đề cập đến benchmark
 *
 * '''Cách sử dụng:'''
 * {{{
 * val builder = new PromptBuilder()
 *
 * // Tạo prompt từ template (Track A)
 * val prompt = builder.buildFromTemplate(
 *   template = StatefulAggregationTemplate(),
 *   scenarioDescription = "Compute revenue statistics by country for an e-commerce platform"
 * )
 *
 * // Tạo prompt tùy chỉnh
 * val prompt = builder.build(
 *   problemStatement = "...",
 *   dataSpec         = mySpec,
 *   includeTrackBHints = true
 * )
 *
 * println(prompt.systemMessage)
 * println(prompt.userMessage)
 * }}}
 *
 * @see [[LLMClient]] để gửi prompt đi và nhận code về
 * @see [[LogicTemplate]] để biết nguồn của task description
 */
class PromptBuilder {

  /**
   * Xây dựng prompt đầy đủ từ một [[LogicTemplate]] và scenario description.
   *
   * Scenario description là kết quả của bước Scenario Mutation:
   * cùng một template nhưng được diễn đạt với ngữ cảnh nghiệp vụ khác nhau.
   *
   * @param template            Template định nghĩa logic và data spec
   * @param scenarioDescription Mô tả bài toán theo ngữ cảnh nghiệp vụ cụ thể
   * @param includeTrackBHints  Có thêm gợi ý về tối ưu hóa không (Track B)
   * @return                    Prompt hoàn chỉnh
   */
  def buildFromTemplate(
    template: LogicTemplate,
    scenarioDescription: String,
    includeTrackBHints: Boolean = false
  ): BenchmarkPrompt = {
    build(
      problemStatement   = s"$scenarioDescription\n\n${template.taskDescription}",
      dataSpec           = template.defaultDataSpec,
      technicalConstraints = template.technicalConstraints,
      includeTrackBHints = includeTrackBHints
    )
  }

  /**
   * Xây dựng prompt từ một [[MutatedScenario]] đã sinh.
   */
  def buildWithMutatedScenario(
    template: LogicTemplate,
    scenario: MutatedScenario,
    includeTrackBHints: Boolean = false
  ): BenchmarkPrompt = {
    val fullStatement = s"${scenario.toFormattedText}\n${template.taskDescription}"
    val allConstraints = (template.technicalConstraints ++ scenario.requirements).distinct
    build(
      problemStatement     = fullStatement,
      dataSpec             = template.defaultDataSpec,
      technicalConstraints = allConstraints,
      includeTrackBHints   = includeTrackBHints
    )
  }

  /**
   * Tự động sinh prompt đột biến theo seed cho một [[LogicTemplate]].
   */
  def buildWithMutation(
    template: LogicTemplate,
    seed: Long = 42L,
    includeTrackBHints: Boolean = false
  ): BenchmarkPrompt = {
    val scenario = ScenarioMutator.mutate(template, seed)
    buildWithMutatedScenario(template, scenario, includeTrackBHints)
  }

  /**
   * Sinh hàng loạt BenchmarkPrompt cho danh sách các template.
   *
   * @param templates            List các template
   * @param scenariosPerTemplate Số kịch bản đột biến cho mỗi template
   * @param includeTrackBHints   Có kèm gợi ý tối ưu không
   * @return                     List các cặp (templateId, BenchmarkPrompt)
   */
  def buildBatch(
    templates: Seq[LogicTemplate] = scalacodebench.tasks.LogicTemplateRegistry.all,
    scenariosPerTemplate: Int = 1,
    includeTrackBHints: Boolean = false
  ): List[(String, BenchmarkPrompt)] = {
    templates.flatMap { template =>
      val scenarios = ScenarioMutator.generateScenarios(template, scenariosPerTemplate)
      scenarios.map { scenario =>
        template.id -> buildWithMutatedScenario(template, scenario, includeTrackBHints)
      }
    }.toList
  }

  /**
   * Lưu danh sách BenchmarkPrompt ra file JSON đĩa.
   *
   * @param prompts    Danh sách cặp (templateId, BenchmarkPrompt)
   * @param outputPath Đường dẫn file JSON đầu ra
   */
  def savePromptsToJson(prompts: List[(String, BenchmarkPrompt)], outputPath: String): Unit = {
    val jsonItems = prompts.map { case (id, p) =>
      s"""{
         |  "templateId": "$id",
         |  "estimatedTokens": ${p.estimatedTokenCount},
         |  "systemMessage": "${escapeJson(p.systemMessage)}",
         |  "userMessage": "${escapeJson(p.userMessage)}"
         |}""".stripMargin
    }.mkString(",\n")

    val fullJson = s"[\n$jsonItems\n]"
    val path = java.nio.file.Paths.get(outputPath)
    Option(path.getParent).foreach { parent =>
      if (!java.nio.file.Files.exists(parent)) java.nio.file.Files.createDirectories(parent)
    }
    java.nio.file.Files.write(path, fullJson.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    println(s"[PromptBuilder] Saved ${prompts.size} prompt(s) to JSON file: $outputPath")
  }

  private def escapeJson(s: String): String =
    s.replace("\\", "\\\\")
     .replace("\"", "\\\"")
     .replace("\n", "\\n")
     .replace("\r", "\\r")
     .replace("\t", "\\t")

  /**
   * Xây dựng prompt từ các thành phần rời.
   *
   * @param problemStatement     Mô tả bài toán đầy đủ
   * @param dataSpec             Đặc tả dữ liệu đầu vào
   * @param technicalConstraints Danh sách ràng buộc kỹ thuật (có thể rỗng)
   * @param includeTrackBHints   Có thêm gợi ý tối ưu hóa không
   * @return                     [[BenchmarkPrompt]] gồm system + user message
   */
  def build(
    problemStatement: String,
    dataSpec: DataSpecification,
    technicalConstraints: List[String] = List.empty,
    includeTrackBHints: Boolean = false
  ): BenchmarkPrompt = {
    BenchmarkPrompt(
      systemMessage = buildSystemMessage(),
      userMessage   = buildUserMessage(
        problemStatement, dataSpec, technicalConstraints, includeTrackBHints
      )
    )
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Private builders
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Xây dựng system message - định nghĩa role và output format.
   */
  private def buildSystemMessage(): String = {
    """You are an expert Scala and Apache Spark engineer.
      |Your task is to write correct, efficient Spark DataFrame transformations.
      |
      |RULES:
      |1. Return ONLY the Scala function body. No imports, no object/class wrappers.
      |2. The function signature is already provided in the template below.
      |3. Use only the Spark DataFrame API (spark.sql.functions._).
      |4. Do NOT use SparkContext, RDDs, or collect() unnecessarily.
      |5. Handle null values properly in aggregations and joins.
      |6. The function must compile with Scala 2.12 and Spark 3.5.
      |7. Do NOT add explanatory comments - only return working code.
      |""".stripMargin.trim
  }

  /**
   * Xây dựng user message - bài toán cụ thể cần giải.
   */
  private def buildUserMessage(
    problemStatement: String,
    dataSpec: DataSpecification,
    technicalConstraints: List[String],
    includeTrackBHints: Boolean
  ): String = {
    val sb = new StringBuilder

    // Section 1: Problem
    sb.append("## Problem\n")
    sb.append(problemStatement.trim)
    sb.append("\n\n")

    // Section 2: Input Data Schema
    sb.append("## Input DataFrame Schema\n")
    sb.append(s"Dataset: `${dataSpec.name}`\n")
    sb.append(s"Row count: ~${dataSpec.rowCount}\n\n")
    sb.append("| Column | Type | Description |\n")
    sb.append("|--------|------|-------------|\n")
    dataSpec.fields.foreach { f =>
      sb.append(s"| `${f.name}` | `${f.dataType}` | ${f.describeDistribution} |\n")
    }
    sb.append("\n")

    // Section 3: Data Characteristics (các phenomenon)
    if (dataSpec.hasSkew || dataSpec.hasLateEvents || dataSpec.hasNullHeavy) {
      sb.append("## Data Characteristics\n")
      if (dataSpec.hasSkew) {
        sb.append(s"- **Data Skew**: ~${(dataSpec.phenomena.skewFactor * 100).toInt}% of records share the same dominant key value\n")
      }
      if (dataSpec.hasLateEvents) {
        sb.append(s"- **Late Events**: ~${(dataSpec.phenomena.lateEventRate * 100).toInt}% of events arrive late (after watermark)\n")
      }
      if (dataSpec.hasNullHeavy) {
        sb.append(s"- **Nullable Fields**: ~${(dataSpec.phenomena.nullRate * 100).toInt}% of optional fields may be null\n")
      }
      if (dataSpec.phenomena.schemaEvolution) {
        sb.append("- **Schema Evolution**: Some records may have additional or missing fields\n")
      }
      sb.append("\n")
    }

    // Section 4: Technical Constraints
    if (technicalConstraints.nonEmpty) {
      sb.append("## Requirements\n")
      technicalConstraints.foreach { c => sb.append(s"- $c\n") }
      sb.append("\n")
    }

    // Section 5: Track B optimization hints (optional)
    if (includeTrackBHints) {
      sb.append("## Performance Hints\n")
      sb.append("- Consider using broadcast join if one side is small (< 10MB)\n")
      sb.append("- Handle data skew with salting or repartitioning if needed\n")
      sb.append("- Avoid unnecessary shuffles (multiple groupBy/join operations)\n")
      sb.append("- Prefer built-in Spark functions over UDFs for better performance\n")
      sb.append("\n")
    }

    // Section 6: Code template
    sb.append("## Code Template\n")
    sb.append("Complete the following function:\n\n")
    sb.append("```scala\n")
    sb.append(buildCodeTemplate(dataSpec))
    sb.append("```\n")

    sb.toString()
  }

  /**
   * Tạo khung code (function signature) mà LLM cần điền implementation.
   */
  private def buildCodeTemplate(dataSpec: DataSpecification): String = {
    s"""import org.apache.spark.sql.{DataFrame, functions => F}
       |
       |def transform(inputDF: DataFrame): DataFrame = {
       |  // Available columns: ${dataSpec.fieldNames.map(n => s"`$n`").mkString(", ")}
       |  // TODO: Implement your solution here
       |  ???
       |}
       |""".stripMargin
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Data classes
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Prompt hoàn chỉnh để gửi cho LLM.
 *
 * @param systemMessage Định nghĩa role và output format (thường không thay đổi)
 * @param userMessage   Bài toán cụ thể cần giải (thay đổi theo từng task)
 */
case class BenchmarkPrompt(
  systemMessage: String,
  userMessage: String
) {
  /**
   * Tổng độ dài prompt (dùng để estimate token count).
   * Ước tính thô: 1 token ≈ 4 ký tự.
   */
  def estimatedTokenCount: Int = (systemMessage.length + userMessage.length) / 4

  /**
   * Format prompt dưới dạng chuỗi đầy đủ để debug hoặc log.
   */
  def toFullText: String =
    s"=== SYSTEM ===\n$systemMessage\n\n=== USER ===\n$userMessage"

  /**
   * Chuyển sang format OpenAI chat messages.
   */
  def toOpenAIMessages: List[Map[String, String]] = List(
    Map("role" -> "system", "content" -> systemMessage),
    Map("role" -> "user",   "content" -> userMessage)
  )
}

/**
 * Companion object với các scenario descriptions mẫu.
 * Những descriptions này là kết quả của bước "Scenario Mutation" trong báo cáo.
 */
object ScenarioDescriptions {

  def forTemplate(template: LogicTemplate): String = template.id match {
    case "stateful_aggregation" => ecommerceRevenue
    case "sliding_window_analytics" => streamingRevenueWindow
    case "incremental_upsert" => transactionEnrichment
    case "slowly_changing_dimensions" => transactionEnrichment
    case "skewed_join_processing" => transactionEnrichment
    case other => s"Solve the ${template.name} task using Spark DataFrame transformations."
  }

  // Stateful Aggregation scenarios
  val ecommerceRevenue: String =
    "You are building a data pipeline for an e-commerce platform. " +
    "Compute revenue statistics grouped by country from a transactions DataFrame."

  val adClickAnalytics: String =
    "You are working on an online advertising system. " +
    "Count valid clicks and total bid prices per campaign from a click events DataFrame."

  val iotTemperatureMonitoring: String =
    "You are processing data from an IoT sensor network. " +
    "Calculate average, min, and max temperature readings grouped by region."

  // Sliding Window scenarios
  val streamingRevenueWindow: String =
    "You are building a real-time revenue dashboard. " +
    "Compute total revenue per country in 1-hour tumbling windows using event time."

  val clickRateWindow: String =
    "You are analyzing real-time click-through rates. " +
    "Count clicks per campaign in 1-hour windows, handling late-arriving click events."

  // Skewed Join scenarios
  val transactionEnrichment: String =
    "You are enriching transaction records with country metadata. " +
    "Join a large transactions DataFrame with a small country lookup table."

  val campaignPerformance: String =
    "You are computing campaign performance metrics. " +
    "Join click events with campaign metadata to compute revenue by campaign name."
}
