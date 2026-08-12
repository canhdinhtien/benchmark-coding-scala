package scalacodebench.mutator

import scalacodebench.tasks.LogicTemplate
import scala.util.Random

/**
 * Mô tả một bài toán nghiệp vụ sau khi được đột biến ngữ cảnh (Scenario Mutation).
 *
 * @param domain       Miền ứng dụng (E-Commerce, FinTech, IoT, AdTech, Logistics,...)
 * @param title        Tiêu đề bài toán nghiệp vụ
 * @param description  Mô tả chi tiết câu hỏi nghiệp vụ
 * @param requirements Các yêu cầu đầu ra cụ thể
 */
case class MutatedScenario(
  domain: String,
  title: String,
  description: String,
  requirements: List[String] = List.empty
) {
  /**
   * Chuyển đổi thành chuỗi mô tả bài toán định dạng Markdown.
   */
  def toFormattedText: String = {
    val sb = new StringBuilder
    sb.append(s"### [$domain] $title\n\n")
    sb.append(s"$description\n\n")
    if (requirements.nonEmpty) {
      sb.append("Business Requirements:\n")
      requirements.foreach(r => sb.append(s"  - $r\n"))
    }
    sb.toString()
  }
}

/**
 * Bộ sinh và đột biến câu yêu cầu bài toán (Scenario Mutation Module).
 *
 * Hiện thực hóa Bước 5.2 (Scenario Mutation) trong quy trình xây dựng ScalaCodeBench:
 * Nhận vào một [[LogicTemplate]] trừu tượng và sinh ra nhiều câu yêu cầu bài toán
 * thuộc các miền nghiệp vụ khác nhau nhưng vẫn giữ nguyên logic xử lý nền tảng.
 *
 * Các miền nghiệp vụ được hỗ trợ:
 *  1. E-Commerce & Retail
 *  2. FinTech & Banking
 *  3. IoT & Sensor Networks
 *  4. AdTech & Digital Marketing
 *  5. Logistics & Supply Chain
 *  6. Healthcare & Medical Telemetry
 *  7. Gaming & Esports Analytics
 *  8. Cybersecurity & Network Log Analytics
 *
 * Hỗ trợ 2 chế độ:
 *  - Offline (Rule/Template-based): Sinh bài toán ngẫu nhiên theo Random Seed (100% reproducible, không cần API key).
 *  - Online (LLM-backed): Gọi LLM để sinh bài toán mới hoàn toàn nếu có API key.
 */
object ScenarioMutator {

  /** Danh sách 8 miền ứng dụng Big Data phổ biến */
  val SupportedDomains: List[String] = List(
    "E-Commerce & Retail",
    "FinTech & Banking",
    "IoT & Sensor Networks",
    "AdTech & Digital Marketing",
    "Logistics & Supply Chain",
    "Healthcare & Telemetry",
    "Gaming & Live Streaming",
    "Cybersecurity & Log Analytics"
  )

  /**
   * Sinh một câu yêu cầu bài toán đột biến ngẫu nhiên theo seed cho một [[LogicTemplate]].
   *
   * @param template LogicTemplate cần tạo kịch bản
   * @param seed     Random seed để đảm bảo tính tái lập (reproducibility)
   * @return [[MutatedScenario]] chứa tiêu đề, mô tả và yêu cầu nghiệp vụ
   */
  def mutate(template: LogicTemplate, seed: Long = 42L): MutatedScenario = {
    val rng    = new Random(seed)
    val domain = SupportedDomains(rng.nextInt(SupportedDomains.size))
    generateForDomain(template, domain, rng)
  }

  /**
   * Sinh danh sách `count` câu yêu cầu bài toán đa dạng cho một [[LogicTemplate]].
   *
   * @param template LogicTemplate gốc
   * @param count    Số lượng kịch bản cần sinh
   * @param baseSeed Random seed xuất phát
   * @return Danh sách [[MutatedScenario]]
   */
  def generateScenarios(
    template: LogicTemplate,
    count: Int = 5,
    baseSeed: Long = 42L
  ): List[MutatedScenario] = {
    (0 until count).map { idx =>
      mutate(template, seed = baseSeed + idx * 1000L)
    }.toList
  }

  /**
   * Sinh danh sách kịch bản đột biến cho tất cả các LogicTemplates hiện có.
   *
   * @param templates         Danh sách các template (mặc định lấy tất cả từ Registry)
   * @param countPerTemplate  Số kịch bản đột biến sinh ra cho mỗi template
   * @param baseSeed          Base seed để đảm bảo tính tái lập
   * @return                  Map từ templateId -> List[MutatedScenario]
   */
  def mutateAllTemplates(
    templates: Seq[LogicTemplate] = scalacodebench.tasks.LogicTemplateRegistry.all,
    countPerTemplate: Int = 3,
    baseSeed: Long = 42L
  ): Map[String, List[MutatedScenario]] = {
    templates.map { t =>
      t.id -> generateScenarios(t, countPerTemplate, baseSeed)
    }.toMap
  }

  /**
   * Đột biến câu yêu cầu bài toán sử dụng LLM thật (khi có OpenAI / Gemini API Key).
   *
   * @param llmClient Client LLM đã cấu hình
   * @param template  LogicTemplate cần tạo kịch bản
   * @return [[MutatedScenario]] sinh bởi LLM
   */
  def mutateWithLLM(llmClient: LLMClient, template: LogicTemplate): MutatedScenario = {
    val promptText =
      s"""You are a Big Data Domain Expert.
         |Create a new, realistic business problem statement based on the following technical pattern:
         |
         |Pattern ID: ${template.id}
         |Pattern Name: ${template.name}
         |Pattern Description: ${template.description}
         |Technical Constraints: ${template.technicalConstraints.mkString("; ")}
         |
         |Pick one industry (e.g. E-commerce, Gaming, Healthcare, Finance, Logistics).
         |Return ONLY a JSON object with this exact format:
         |{
         |  "domain": "<Industry Name>",
         |  "title": "<Short Business Task Title>",
         |  "description": "<2-3 sentences explaining the business context and objective>",
         |  "requirements": ["<Requirement 1>", "<Requirement 2>", "<Requirement 3>"]
         |}
         |""".stripMargin

    val prompt = BenchmarkPrompt(
      systemMessage = "You generate realistic data engineering problem statements in JSON format.",
      userMessage   = promptText
    )

    try {
      val rawCode = llmClient.generateCode(prompt)
      // Extract properties basic parsing
      val domainMatch = """"domain"\s*:\s*"([^"]+)"""".r.findFirstMatchIn(rawCode).map(_.group(1)).getOrElse("General Data Engineering")
      val titleMatch  = """"title"\s*:\s*"([^"]+)"""".r.findFirstMatchIn(rawCode).map(_.group(1)).getOrElse(template.name)
      val descMatch   = """"description"\s*:\s*"([^"]+)"""".r.findFirstMatchIn(rawCode).map(_.group(1)).getOrElse(template.taskDescription)

      MutatedScenario(
        domain = domainMatch,
        title  = titleMatch,
        description = descMatch,
        requirements = template.technicalConstraints
      )
    } catch {
      case _: Exception =>
        // Fallback sang rule-based nếu LLM call gặp sự cố
        mutate(template, seed = System.currentTimeMillis())
    }
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Private domain generators (Rule-based Offline Generator)
  // ─────────────────────────────────────────────────────────────────────────

  private def generateForDomain(
    template: LogicTemplate,
    domain: String,
    rng: Random
  ): MutatedScenario = {

    template.id match {

      case "stateful_aggregation" =>
        domain match {
          case "E-Commerce & Retail" =>
            MutatedScenario(
              domain = domain,
              title  = "E-Commerce Regional Revenue & Order Aggregation",
              description = "An online retail platform needs to compute total gross revenue, total completed order count, and average order value grouped by buyer country.",
              requirements = List(
                "Filter out canceled transactions",
                "Group metrics by buyer country",
                "Sort output by total gross revenue descending"
              )
            )

          case "FinTech & Banking" =>
            MutatedScenario(
              domain = domain,
              title  = "Cross-Border Transfer Volume Analysis",
              description = "A global remittance service processes Millions of daily transfers. Compute total transfer volume, total transaction count, and average transfer fee per destination country.",
              requirements = List(
                "Handle missing or zero fees cleanly",
                "Aggregate total volume and transaction count by destination country",
                "Order results by total transfer volume descending"
              )
            )

          case "IoT & Sensor Networks" =>
            MutatedScenario(
              domain = domain,
              title  = "Industrial Sensor Telemetry Aggregation",
              description = "A smart factory monitors thousands of machine sensors. Compute total operating metrics, reading count, and average temperature for each sensor region.",
              requirements = List(
                "Ignore null temperature readings",
                "Group by region identifier",
                "Output summary statistics ordered by total reading count"
              )
            )

          case "AdTech & Digital Marketing" =>
            MutatedScenario(
              domain = domain,
              title  = "Campaign Performance & Click Revenue Aggregation",
              description = "An ad network tracks user clicks. Aggregate total bid spend, total click count, and average bid price per ad campaign.",
              requirements = List(
                "Exclude invalid or fraud-flagged clicks",
                "Aggregate total bid price and click count by campaign",
                "Sort output by total spend descending"
              )
            )

          case _ =>
            MutatedScenario(
              domain = domain,
              title  = s"$domain Data Metric Aggregation",
              description = s"Build an aggregated summary of metrics for $domain data grouped by key entity.",
              requirements = List(
                "Compute sum, count, and average metrics",
                "Handle null values gracefully",
                "Sort output deterministically"
              )
            )
        }

      case "sliding_window" =>
        domain match {
          case "E-Commerce & Retail" =>
            MutatedScenario(
              domain = domain,
              title  = "Real-Time Flash Sale Hourly Window Analytics",
              description = "During a mega flash sale event, compute revenue and purchase frequency in 1-hour tumbling windows based on transaction event time.",
              requirements = List(
                "Group by 1-hour event time tumbling window and country",
                "Filter late-arriving events older than watermark threshold",
                "Return window_start, window_end, country, event_count, total_amount"
              )
            )

          case "Gaming & Live Streaming" =>
            MutatedScenario(
              domain = domain,
              title  = "Live Stream Gift & Chat Event Windowing",
              description = "A live streaming platform aggregates virtual gift donations in 1-hour windows to update real-time creator leaderboards.",
              requirements = List(
                "Use event timestamp as window dimension",
                "Calculate total gift value per 1-hour window per streamer region",
                "Exclude late gift events arriving past window boundary"
              )
            )

          case "Cybersecurity & Log Analytics" =>
            MutatedScenario(
              domain = domain,
              title  = "Hourly Network Intrusion Attempt Monitoring",
              description = "A security operations center monitors firewall traffic logs. Aggregate connection attempts in 1-hour event-time windows by source region.",
              requirements = List(
                "Group logs into 1-hour tumbling windows by event timestamp",
                "Compute connection attempt counts and total bandwidth used",
                "Order output by window start time"
              )
            )

          case _ =>
            MutatedScenario(
              domain = domain,
              title  = s"$domain Real-Time Event Window Analytics",
              description = s"Process streaming event logs from $domain in 1-hour tumbling windows.",
              requirements = List(
                "Use event_time timestamp dimension",
                "Group by 1-hour tumbling window and key",
                "Compute count and sum metrics per window"
              )
            )
        }

      case "skewed_join" =>
        domain match {
          case "Logistics & Supply Chain" =>
            MutatedScenario(
              domain = domain,
              title  = "Package Delivery Enrichment with Destination Metadata",
              description = "A logistics company enriches high-volume package tracking logs (skewed towards major hub cities) with a small city metadata lookup table.",
              requirements = List(
                "Perform inner join between package logs and city metadata table",
                "Use broadcast join optimization for the small metadata table",
                "Compute total package volume and average weight per city"
              )
            )

          case "Healthcare & Telemetry" =>
            MutatedScenario(
              domain = domain,
              title  = "Patient Vital Telemetry Enrichment",
              description = "Enrich high-frequency cardiac monitor logs (heavily skewed on ICUs) with hospital ward metadata.",
              requirements = List(
                "Join patient telemetry with ward lookup table",
                "Optimize join against severe key skew",
                "Output aggregated vital metrics by ward name"
              )
            )

          case _ =>
            MutatedScenario(
              domain = domain,
              title  = s"$domain Skewed Lookup Data Enrichment",
              description = s"Enrich a high-volume event stream in $domain with a static lookup reference table.",
              requirements = List(
                "Join event stream with reference lookup table",
                "Optimize execution when key distribution is skewed",
                "Produce aggregated summary with lookup names"
              )
            )
        }

      case "incremental_upsert" =>
        MutatedScenario(
          domain = domain,
          title  = s"$domain Incremental Record Deduplication & Upsert",
          description = s"Process incoming stream updates for $domain entity state table, deduplicating updates to keep only the latest state per entity ID.",
          requirements = List(
            "Partition by primary entity ID",
            "Order updates by event time descending to select the latest update",
            "Produce exactly one current record per entity ID"
          )
        )

      case "slowly_changing_dimensions" =>
        MutatedScenario(
          domain = domain,
          title  = s"$domain Entity History Tracking (SCD Type 2)",
          description = s"Maintain complete historical versions of $domain customer/device profiles over time as attributes evolve.",
          requirements = List(
            "Track effective_start and effective_end timestamps for each change",
            "Flag current active version with is_current = true",
            "Ensure historical version date ranges do not overlap"
          )
        )

      case _ =>
        MutatedScenario(
          domain = domain,
          title  = s"$domain Data Engineering Task",
          description = s"Implement ${template.name} for $domain dataset.",
          requirements = template.technicalConstraints
        )
    }
  }
}
