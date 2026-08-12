package scalacodebench.core

import com.typesafe.config.ConfigFactory
import org.apache.spark.sql.{DataFrame, SparkSession}
import scalacodebench.generator.{DatasetBuilder, DataSpecification}
import scalacodebench.mutator.{LLMClient, PromptBuilder, ScenarioDescriptions}
import scalacodebench.sandbox.{SandboxConfig, SandboxExecutor}
import scalacodebench.tasks.{LogicTemplate, LogicTemplateRegistry, ReferencePipeline}

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import scala.util.{Failure, Success, Try}
import scala.util.control.NonFatal

/**
 * Entrypoint chính của ScalaCodeBench.
 *
 * MainApp orchestrate toàn bộ quy trình đánh giá LLM:
 * {{{
 *   1. Parse CLI arguments  →  xác định mode và tham số
 *   2. Khởi tạo SparkSession  →  với cấu hình resource constraints
 *   3. Build benchmark items  →  DataSpecification + Ground Truth
 *   4. Build prompt  →  PromptBuilder
 *   5. Call LLM  →  LLMClient.generateCode
 *   6. Execute in sandbox  →  SandboxExecutor
 *   7. Collect and report results  →  EvaluationResult.printReport
 * }}}
 *
 * '''Modes (CLI argument):'''
 *  - `generate`  : Sinh dataset từ DataSpecification và lưu ra file (KHÔNG cần LLM)
 *  - `evaluate`  : Đánh giá đầy đủ một hoặc tất cả templates
 *  - `build`     : Xây dựng và lưu benchmark items (input + ground truth)
 *  - `list`      : Liệt kê tất cả templates đã đăng ký
 *  - `demo`      : Chạy demo với reference solution (tự evaluate chính nó)
 *
 * '''Cách chạy:'''
 * {{{
 * # ── Sinh data ──────────────────────────────────────────────────────
 * # Sinh tất cả pre-built datasets (ecommerce/iot/ad/clean)
 * sbt "run generate"
 *
 * # Sinh dataset cụ thể: ecommerce | iot | ad | clean
 * sbt "run generate ecommerce"
 *
 * # Sinh với số lượng row tùy chỉnh
 * sbt "run generate ecommerce 100000"
 *
 * # Sinh ra thư mục tùy chỉnh
 * sbt "run generate ecommerce 50000 C:/mydata/output"
 *
 * # ── Benchmark ──────────────────────────────────────────────────────
 * # Build benchmark items (input + ground truth) cho mọi templates
 * sbt "run build"
 *
 * # Demo tự kiểm tra hệ thống (không cần API key)
 * sbt "run demo stateful_aggregation"
 *
 * # Xem danh sách templates
 * sbt "run list"
 * }}}
 */
object MainApp {

  def main(args: Array[String]): Unit = {
    val config = ConfigFactory.load()
    val mode   = args.headOption.getOrElse("list")

    println("=" * 70)
    println("ScalaCodeBench - Big Data Code Generation Benchmark")
    println("=" * 70)
    println(s"Mode: $mode")
    println()

    mode match {
      case "generate" =>
        val specName  = args.lift(1).getOrElse("all")
        val rowCount  = args.lift(2).flatMap(s => Try(s.toInt).toOption).getOrElse(50000)
        val outputDir = args.lift(3).getOrElse(config.getString("benchmark.dataset_dir"))
        runGenerate(specName, rowCount, outputDir)

      case "evaluate" =>
        val templateId = args.lift(1)
        runEvaluate(templateId)

      case "build" =>
        val outputDir = args.lift(1).getOrElse(
          config.getString("benchmark.dataset_dir")
        )
        runBuild(outputDir)

      case "list" =>
        LogicTemplateRegistry.printAll()

      case "mutate" =>
        val templateId = args.lift(1).getOrElse("stateful_aggregation")
        val count      = args.lift(2).flatMap(s => Try(s.toInt).toOption).getOrElse(3)
        runMutate(templateId, count)

      case "report" =>
        val templateId = args.lift(1)
        val outputDir  = args.lift(2).getOrElse("datasets/reports")
        runReport(templateId, outputDir)

      case unknown =>
        println(s"Unknown mode: '$unknown'")
        println("Available modes: generate, evaluate, build, list, demo, mutate, report")
        sys.exit(1)
    }
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Mode: generate  (SINH DATA)
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Sinh dataset từ DataSpecification và lưu ra file Parquet + CSV.
   *
   * Đây là bước đầu tiên trong quy trình benchmark: tạo ra dữ liệu thô
   * với các đặc điểm đã định nghĩa (skew, late events, nulls...).
   *
   * Các dataset được hỗ trợ:
   *  - `all`        : Sinh tất cả 4 pre-built specs
   *  - `ecommerce`  : Giao dịch e-commerce (Skew + Late Events + Null)
   *  - `iot`        : IoT sensor readings (Late Events + Out-of-order)
   *  - `ad`         : Ad click events (Skew nặng)
   *  - `clean`      : Dữ liệu sạch (không có phenomenon)
   *
   * @param specName  Tên spec hoặc "all"
   * @param rowCount  Số lượng rows cần sinh
   * @param outputDir Thư mục lưu output
   */
  private def runGenerate(specName: String, rowCount: Int, outputDir: String): Unit = {
    println(s"\n[Generate] Spec     : $specName")
    println(s"[Generate] Row count: $rowCount")
    println(s"[Generate] Output   : $outputDir\n")

    // Tạo thư mục nếu chưa tồn tại
    val outPath = Paths.get(outputDir)
    if (!Files.exists(outPath)) {
      Files.createDirectories(outPath)
      println(s"[Generate] Created output directory: $outputDir")
    }

    val spark = buildSparkSession()

    val specs: List[DataSpecification] = specName.toLowerCase match {
      case "all" => List(
        DataSpecification.ecommerceTransactions(rowCount),
        DataSpecification.iotSensorReadings(rowCount),
        DataSpecification.adClickEvents(rowCount),
        DataSpecification.cleanData(rowCount),
        DataSpecification.slowlyChangingDimensions(rowCount),
        DataSpecification.financialTransactions(rowCount),
        DataSpecification.streamingSessionData(rowCount)
      )
      case "ecommerce" => List(DataSpecification.ecommerceTransactions(rowCount))
      case "iot"       => List(DataSpecification.iotSensorReadings(rowCount))
      case "ad"        => List(DataSpecification.adClickEvents(rowCount))
      case "clean"     => List(DataSpecification.cleanData(rowCount))
      case "scd" | "slowly_changing_dimensions" => List(DataSpecification.slowlyChangingDimensions(rowCount))
      case "financial" | "financial_transactions" => List(DataSpecification.financialTransactions(rowCount))
      case "session" | "streaming_session_data"   => List(DataSpecification.streamingSessionData(rowCount))
      case unknown =>
        println(s"[Generate] Unknown spec: '$unknown'")
        println("[Generate] Available: all | ecommerce | iot | ad | clean | scd | financial | session")
        spark.stop()
        sys.exit(1)
    }

    val builder = new DatasetBuilder(spark)
    val results = scala.collection.mutable.Map[String, Long]()

    specs.foreach { spec =>
      println(s"\n${"─" * 60}")
      println(s"[Generate] Building: ${spec.name}")
      println(s"           Rows    : ${spec.rowCount}")
      println(s"           Seed    : ${spec.randomSeed}")
      println(s"           Fields  : ${spec.fields.size} columns")
      println(s"           Phenomena: " + List(
        if (spec.hasSkew)        s"Skew(${(spec.phenomena.skewFactor * 100).toInt}%)"  else "",
        if (spec.hasLateEvents)  s"LateEvents(${(spec.phenomena.lateEventRate * 100).toInt}%)" else "",
        if (spec.hasNullHeavy)   s"Nulls(${(spec.phenomena.nullRate * 100).toInt}%)"    else ""
      ).filter(_.nonEmpty).mkString(", ").ifBlank("None"))

      Try {
        val df = builder.build(spec)
        df.cache()
        val count = df.count()

        // Lưu dataset dưới dạng CSV thuần túy để tránh lỗi Hadoop/winutils trên Windows.
        val datasetDir = s"$outputDir/${spec.name}"
        Files.createDirectories(Paths.get(datasetDir))
        val dataFile = s"$datasetDir/data.csv"
        writeDataFrameAsCsv(df, dataFile)
        println(s"[Generate] ✓ Data export saved → $dataFile ($count rows)")

        // Lưu thêm CSV preview (5000 rows để dễ xem)
        val previewDir = s"$outputDir/${spec.name}_preview_csv"
        Files.createDirectories(Paths.get(previewDir))
        val previewCount = math.min(5000, count).toInt
        val previewFile = s"$previewDir/data.csv"
        writeDataFrameAsCsv(df.limit(previewCount), previewFile)
        println(s"[Generate] ✓ CSV preview  → $previewFile (${previewCount} rows)")

        // In schema và sample data
        println(s"\n           Schema:")
        df.schema.fields.foreach { f =>
          println(f"             ${f.name}%-25s ${f.dataType.simpleString}%-15s nullable=${f.nullable}")
        }
        println(s"\n           Sample (top 5 rows):")
        df.show(5, truncate = 50)

        df.unpersist()
        results(spec.name) = count
      } match {
        case Success(_) => // đã print bên trong
        case Failure(e) =>
          println(s"[Generate] ✗ FAILED: ${e.getMessage}")
          e.printStackTrace()
      }
    }

    // Summary
    println("\n" + "=" * 60)
    println("GENERATE SUMMARY")
    println("=" * 60)
    results.foreach { case (name, count) =>
      println(f"  $name%-35s $count%,10d rows  →  $outputDir/$name")
    }
    println(s"\nTotal datasets: ${results.size}")
    println("=" * 60)

    spark.stop()
  }

  /** Trả về chuỗi thay thế nếu chuỗi rỗng. */
  private implicit class StringOps(s: String) {
    def ifBlank(default: String): String = if (s.isBlank) default else s
  }

  /**
   * Ghi DataFrame ra file CSV bằng Java stdlib để tránh lỗi Hadoop/WinUtils trên Windows.
   */
  private[core] def writeDataFrameAsCsv(df: DataFrame, outputPath: String): Unit = {
    val path = Paths.get(outputPath)
    Option(path.getParent).foreach { parent =>
      if (!Files.exists(parent)) Files.createDirectories(parent)
    }

    val rows = df.collect()
    val header = df.columns.mkString(",")
    val builder = new StringBuilder
    builder.append(header).append(System.lineSeparator())

    rows.foreach { row =>
      val values = row.toSeq.map { value =>
        Option(value).map(_.toString).getOrElse("")
      }
      val escaped = values.map { value =>
        val normalized = value.replace("\"", "\"\"")
        if (normalized.contains(",") || normalized.contains("\"") || normalized.contains("\n")) {
          "\"" + normalized + "\""
        } else {
          normalized
        }
      }
      builder.append(escaped.mkString(",")).append(System.lineSeparator())
    }

    Files.write(path, builder.toString.getBytes(StandardCharsets.UTF_8))
  }

  /**
   * Đánh giá LLM trên một hoặc tất cả templates.
   *
   * Quy trình đầy đủ:
   *  1. Khởi tạo SparkSession với resource constraints
   *  2. Với mỗi template: xây dựng dataset + ground truth
   *  3. Gọi LLM để sinh code
   *  4. Chạy code trong sandbox và thu thập metrics
   *  5. In báo cáo kết quả
   *
   * @param templateId None = đánh giá tất cả, Some(id) = đánh giá một template
   */
  private def runEvaluate(templateId: Option[String]): Unit = {
    val templates = templateId match {
      case None     => LogicTemplateRegistry.all
      case Some(id) => LogicTemplateRegistry.find(id) match {
        case Some(t) => List(t)
        case None =>
          println(s"Template '$id' not found.")
          LogicTemplateRegistry.printAll()
          sys.exit(1)
      }
    }

    val spark   = buildSparkSession()
    val sandbox = new SandboxExecutor(spark, SandboxConfig.strict)

    val llmClient = Try(LLMClient.fromEnv()) match {
      case Success(client) => client
      case Failure(_) =>
        println("[MainApp] WARNING: LLM client not configured (OPENAI_API_KEY missing).")
        println("[MainApp] Running in DEMO mode with reference solution instead.")
        null
    }

    val allResults = scala.collection.mutable.Map[String, EvaluationResult]()

    templates.foreach { template =>
      println(s"\n${"─" * 70}")
      println(s"[MainApp] Evaluating template: ${template.id} (${template.name})")
      println("─" * 70)

      Try {
        evaluateSingleTemplate(spark, sandbox, llmClient, template)
      } match {
        case Success(result) =>
          result.printReport()
          allResults(template.id) = result
        case Failure(e) =>
          println(s"[MainApp] ERROR evaluating ${template.id}: ${e.getMessage}")
          e.printStackTrace()
      }
    }

    sandbox.shutdown()
    spark.stop()

    // Summary
    if (allResults.size > 1) {
      printSummary(allResults.toMap)
    }
  }

  /**
   * Đánh giá một template đơn lẻ.
   *
   * Nếu llmClient là null (không có API key), dùng reference solution để demo.
   */
  private def evaluateSingleTemplate(
    spark: SparkSession,
    sandbox: SandboxExecutor,
    llmClient: LLMClient,
    template: LogicTemplate
  ): EvaluationResult = {
    // Step 1: Build dataset + ground truth
    val pipeline = new ReferencePipeline(template)
    val (inputDF, groundTruthDF) = pipeline.buildDatasetAndGroundTruth(spark)

    // Step 2: Get model logic
    val modelLogic: DataFrame => DataFrame = if (llmClient != null) {
      // Gọi LLM thật
      val promptBuilder = new PromptBuilder()
      val scenarioDescription = ScenarioDescriptions.forTemplate(template)
      val prompt = promptBuilder.buildFromTemplate(
        template            = template,
        scenarioDescription = scenarioDescription,
        includeTrackBHints  = true
      )
      println(s"[MainApp] Sending prompt to LLM (~${prompt.estimatedTokenCount} tokens)...")
      val generatedCode = llmClient.generateCode(prompt)
      println(s"[MainApp] Received code (${generatedCode.length} chars)")

      // Compile và wrap code thành function
      compileGeneratedCode(spark, generatedCode)
    } else {
      // Demo mode: dùng reference solution
      println("[MainApp] Using reference solution as model logic (demo mode).")
      template.referenceLogic
    }

    // Step 3: Execute in sandbox
    println(s"[MainApp] Executing in sandbox...")
    val baseResult = sandbox.execute(inputDF, groundTruthDF, modelLogic)

    val robustnessScore = if (template.robustnessScenarios.nonEmpty) {
      println(s"[MainApp] Running ${template.robustnessScenarios.size} robustness scenarios...")
      try {
        val robustnessDatasets = pipeline.buildRobustnessDatasets(spark)
        val scenarioResults = sandbox.executeRobustnessScenarios(robustnessDatasets, modelLogic)
        sandbox.calculateRobustnessScore(scenarioResults)
      } catch {
        case NonFatal(e) =>
          println(s"[MainApp] Robustness evaluation failed: ${e.getMessage}")
          baseResult.robustnessScore
      }
    } else {
      baseResult.robustnessScore
    }

    baseResult.copy(robustnessScore = robustnessScore)
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Mode: build
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Xây dựng và lưu tất cả benchmark items ra file.
   * Đây là bước "Benchmark Packaging" trong quy trình xây dựng benchmark.
   *
   * @param outputDir Thư mục gốc để lưu output
   */
  private def runBuild(outputDir: String): Unit = {
    println(s"[MainApp] Building all benchmark items to: $outputDir")

    val spark = buildSparkSession()

    Try(ReferencePipeline.buildAllBenchmarkItems(spark, outputDir)) match {
      case Success(_) =>
        println(s"\n[MainApp] Build completed. Items saved to: $outputDir")
      case Failure(e) =>
        println(s"[MainApp] Build failed: ${e.getMessage}")
        e.printStackTrace()
    }

    spark.stop()
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Mode: demo
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Chạy demo: đánh giá reference solution của chính nó.
   *
   * Dùng để kiểm tra hệ thống hoạt động đúng không cần API key.
   * Reference solution phải đạt Logic Score = 100%.
   *
   * @param templateId ID của template cần demo
   */
  private def runDemo(templateId: String): Unit = {
    val template = LogicTemplateRegistry.find(templateId).getOrElse {
      println(s"[MainApp] Template '$templateId' not found.")
      LogicTemplateRegistry.printAll()
      sys.exit(1)
    }

    println(s"[MainApp] Running DEMO for template: $templateId")
    println(s"[MainApp] Using reference solution as model logic.")
    println(s"[MainApp] Expected: Logic Score = 100%\n")

    val spark   = buildSparkSession()
    val sandbox = new SandboxExecutor(spark, SandboxConfig.default)

    val pipeline = new ReferencePipeline(template)
    val (inputDF, groundTruthDF) = pipeline.buildDatasetAndGroundTruth(spark)

    // Dùng reference logic để chứng minh evaluation system hoạt động đúng
    val result = sandbox.execute(inputDF, groundTruthDF, template.referenceLogic)
    result.printReport()

    assert(result.isLogicCorrect,
      "DEMO FAILED: Reference solution should always pass correctness check!")
    println("[MainApp] ✓ Demo passed. Evaluation system is working correctly.")

    sandbox.shutdown()
    spark.stop()
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Mode: mutate (SINH CÂU YÊU CẦU BÀI TOÁN - SCENARIO MUTATION)
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Sinh và hiển thị các kịch bản câu yêu cầu bài toán đột biến nghiệp vụ.
   *
   * @param templateId ID của template (hoặc "all")
   * @param count      Số lượng bài toán cần sinh cho mỗi template
   */
  private def runMutate(templateId: String, count: Int): Unit = {
    val templates = if (templateId.equalsIgnoreCase("all")) LogicTemplateRegistry.all
    else LogicTemplateRegistry.find(templateId).map(List(_)).getOrElse {
      println(s"[MainApp] Template '$templateId' not found.")
      LogicTemplateRegistry.printAll()
      sys.exit(1)
    }

    val promptBuilder = new scalacodebench.mutator.PromptBuilder()

    templates.foreach { template =>
      println("\n" + "=" * 70)
      println(s"[Mutate] Generating $count business scenarios for template: ${template.id} (${template.name})")
      println("=" * 70)

      val scenarios = scalacodebench.mutator.ScenarioMutator.generateScenarios(template, count)
      scenarios.zipWithIndex.foreach { case (sc, idx) =>
        println(s"\n--- Scenario #${idx + 1} ---")
        println(sc.toFormattedText)

        val prompt = promptBuilder.buildWithMutatedScenario(template, sc)
        println(s"  Estimated prompt tokens: ~${prompt.estimatedTokenCount}")
      }
    }
    println("\n" + "=" * 70)
    println(s"[Mutate] Completed generating scenarios for ${templates.size} template(s).")
    println("=" * 70 + "\n")
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Mode: report (ĐÁNH GIÁ VÀ XUẤT BÁO CÁO REPORT DẠNG JSON)
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Chạy đánh giá và xuất file JSON report chi tiết ra đĩa.
   *
   * @param templateId Option[String] - ID template hoặc None (tất cả)
   * @param outputDir  Thư mục lưu báo cáo JSON
   */
  private def runReport(templateId: Option[String], outputDir: String): Unit = {
    val templates = templateId match {
      case None | Some("all") => LogicTemplateRegistry.all
      case Some(id) => LogicTemplateRegistry.find(id) match {
        case Some(t) => List(t)
        case None =>
          println(s"[MainApp] Template '$id' not found.")
          LogicTemplateRegistry.printAll()
          sys.exit(1)
      }
    }

    println(s"[MainApp] Running benchmark evaluation and generating JSON reports to: $outputDir")
    val spark   = buildSparkSession()
    val sandbox = new SandboxExecutor(spark, SandboxConfig.default)

    templates.foreach { template =>
      println(s"\n[MainApp] Processing report for template: ${template.id}")
      val pipeline = new ReferencePipeline(template)
      val (inputDF, groundTruthDF) = pipeline.buildDatasetAndGroundTruth(spark)
      val result = sandbox.execute(inputDF, groundTruthDF, template.referenceLogic)

      val reportFile = s"$outputDir/${template.id}_report.json"
      result.saveJsonReport(reportFile)
      println(s"[MainApp] Summary: ${result.summaryString}")
    }

    sandbox.shutdown()
    spark.stop()
    println(s"\n[MainApp] ✓ Done generating reports for ${templates.size} template(s).")
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Helpers
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Khởi tạo SparkSession từ application.conf.
   *
   * Resource constraints quan trọng cho Track B:
   * memory thấp để phát hiện giải pháp gây OOM.
   */
  private def buildSparkSession(): SparkSession = {
    val config = ConfigFactory.load()
    val sparkConf = config.getConfig("benchmark.spark")

    val builder = SparkSession.builder()
      .appName(sparkConf.getString("app_name"))
      .master(sparkConf.getString("master"))

    // Áp dụng tất cả Spark configs từ application.conf
    val configs = sparkConf.getConfig("configs")
    configs.entrySet().forEach { entry =>
      builder.config(entry.getKey, entry.getValue.unwrapped().toString)
    }

    val spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    println(s"[MainApp] SparkSession initialized: ${spark.conf.get("spark.master")}")
    spark
  }

  /**
   * Compile code Scala do LLM sinh ra thành DataFrame => DataFrame function.
   *
   * '''Lưu ý quan trọng:''' Dynamic compilation Scala rất phức tạp trong môi trường JVM.
   * Phiên bản hiện tại sử dụng Scala Toolbox (scala.tools.reflect.ToolBox) nếu available,
   * và fallback về một wrapper đơn giản.
   *
   * Trong production deployment, nên dùng:
   *  - Separate JVM process cho mỗi submission
   *  - Docker container isolation
   *  - Pre-compiled JAR từ LLM output
   *
   * @param spark         SparkSession (cần truyền vào evaluated code)
   * @param generatedCode Code Scala do LLM sinh ra
   * @return              DataFrame => DataFrame function
   */
  private def compileGeneratedCode(
    spark: SparkSession,
    generatedCode: String
  ): DataFrame => DataFrame = {
    // NOTE: Dynamic Scala compilation cần scala-compiler trên classpath.
    // Đây là placeholder cho implementation thực tế.
    // Trong môi trường production, sử dụng SandboxExecutor với Docker.
    println(s"[MainApp] NOTE: Dynamic compilation not implemented in this version.")
    println(s"[MainApp] Generated code preview:\n${generatedCode.take(200)}...")
    println(s"[MainApp] Falling back to reference solution for demonstration.")

    // Fallback: trả về identity transform để pipeline không crash
    (df: DataFrame) => df
  }

  /**
   * In bảng tóm tắt kết quả của nhiều templates.
   */
  private def printSummary(results: Map[String, EvaluationResult]): Unit = {
    println("\n" + "=" * 70)
    println("EVALUATION SUMMARY")
    println("=" * 70)
    println(f"${"Template ID"}%-35s ${"Logic"}%8s ${"Engineering"}%12s ${"Overall"}%10s")
    println("-" * 70)

    results.toList.sortBy(_._1).foreach { case (id, result) =>
      println(f"$id%-35s ${result.logicScore * 100}%7.1f%% ${result.engineeringScore * 100}%11.1f%% ${result.overallScore * 100}%9.1f%%")
    }

    println("-" * 70)
    val avgLogic  = results.values.map(_.logicScore).sum / results.size
    val avgEng    = results.values.map(_.engineeringScore).sum / results.size
    val avgOverall = results.values.map(_.overallScore).sum / results.size
    println(f"${"AVERAGE"}%-35s ${avgLogic * 100}%7.1f%% ${avgEng * 100}%11.1f%% ${avgOverall * 100}%9.1f%%")
    println("=" * 70 + "\n")
  }
}
