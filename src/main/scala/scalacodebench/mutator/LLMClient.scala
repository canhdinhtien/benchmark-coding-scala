package scalacodebench.mutator

import com.typesafe.config.{Config, ConfigFactory}

import java.net.{URI, http => jhttp}
import java.nio.charset.StandardCharsets
import scala.util.{Failure, Success, Try}

/**
 * HTTP client để gọi LLM API và nhận code Scala/Spark do mô hình sinh ra.
 *
 * LLMClient hỗ trợ các provider phổ biến thông qua OpenAI-compatible API:
 *  - OpenAI (GPT-4, GPT-4o...)
 *  - Anthropic Claude (qua proxy hoặc direct API)
 *  - Local models (Ollama, LM Studio)
 *  - Azure OpenAI
 *
 * '''Tính năng:'''
 *  - Retry với exponential backoff khi gặp lỗi transient (5xx, timeout)
 *  - Timeout configurable
 *  - Trích xuất code block từ response markdown
 *  - Rate limiting awareness (nhận biết 429 và đợi)
 *
 * '''Cách sử dụng:'''
 * {{{
 * val client = LLMClient.fromConfig()  // đọc từ application.conf
 *
 * // Hoặc tạo thủ công
 * val client = new LLMClient(LLMClientConfig(
 *   apiKey    = "sk-...",
 *   model     = "gpt-4o",
 *   baseUrl   = "https://api.openai.com/v1",
 *   maxTokens = 2048
 * ))
 *
 * val prompt = new PromptBuilder().buildFromTemplate(template, scenario)
 * val code   = client.generateCode(prompt)
 * println(code)
 * }}}
 *
 * @param config Cấu hình API client
 *
 * @see [[PromptBuilder]] để tạo prompt
 * @see [[LLMClientConfig]] để biết các tùy chọn cấu hình
 */
class LLMClient(val config: LLMClientConfig) {

  // Dùng Java 11 HttpClient (không cần thêm dependency)
  private val httpClient: jhttp.HttpClient = jhttp.HttpClient.newBuilder()
    .connectTimeout(java.time.Duration.ofSeconds(config.connectTimeoutSeconds))
    .build()

  /**
   * Gọi LLM API với prompt và trả về code Scala được sinh ra.
   *
   * @param prompt       Prompt gửi đến LLM
   * @param temperature  Mức độ sáng tạo (0.0 = deterministic, 1.0 = creative)
   * @return             Code Scala thuần (đã strip markdown code blocks)
   * @throws LLMException nếu không thể lấy kết quả sau tất cả retries
   */
  def generateCode(
    prompt: BenchmarkPrompt,
    temperature: Double = 0.2
  ): String = {
    val response = callWithRetry(prompt, temperature)
    extractCode(response)
  }

  /**
   * Gọi LLM k lần và trả về k đoạn code khác nhau.
   * Dùng để tính Pass@k metric.
   *
   * @param prompt      Prompt gửi đến LLM
   * @param k           Số lần sinh
   * @param temperature Temperature cao hơn để tăng diversity (khuyến nghị 0.8)
   * @return            List k đoạn code
   */
  def generateCodeK(
    prompt: BenchmarkPrompt,
    k: Int,
    temperature: Double = 0.8
  ): List[String] = {
    (1 to k).map { i =>
      println(s"[LLMClient] Generating sample $i/$k...")
      Try(generateCode(prompt, temperature)) match {
        case Success(code) => code
        case Failure(e) =>
          println(s"[LLMClient] Sample $i failed: ${e.getMessage}")
          ""  // Empty string đại diện cho failed generation
      }
    }.toList
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Private implementation
  // ─────────────────────────────────────────────────────────────────────────

  /**
   * Gọi API với retry logic.
   *
   * Retry khi:
   *  - HTTP 5xx (server error)
   *  - HTTP 429 (rate limit) - đợi lâu hơn
   *  - Network timeout
   *
   * Không retry khi:
   *  - HTTP 4xx (client error, trừ 429)
   *  - JSON parse error (response không đúng format)
   */
  private def callWithRetry(
    prompt: BenchmarkPrompt,
    temperature: Double
  ): String = {
    var lastError: Throwable = new RuntimeException("No attempts made")
    var delayMs = config.initialRetryDelayMs

    (0 until config.maxRetries).foreach { attempt =>
      if (attempt > 0) {
        println(s"[LLMClient] Retry $attempt/${config.maxRetries - 1} after ${delayMs}ms...")
        Thread.sleep(delayMs)
        delayMs = Math.min(delayMs * 2, config.maxRetryDelayMs) // exponential backoff
      }

      Try(callApi(prompt, temperature)) match {
        case Success(response) => return response
        case Failure(e: RateLimitException) =>
          println(s"[LLMClient] Rate limited. Waiting ${config.rateLimitWaitMs}ms...")
          Thread.sleep(config.rateLimitWaitMs)
          lastError = e
        case Failure(e: TransientException) =>
          println(s"[LLMClient] Transient error: ${e.getMessage}")
          lastError = e
        case Failure(e) =>
          // Non-retryable error
          throw new LLMException(s"Non-retryable error: ${e.getMessage}", e)
      }
    }

    throw new LLMException(
      s"Failed after ${config.maxRetries} attempts. Last error: ${lastError.getMessage}",
      lastError
    )
  }

  /**
   * Một lần gọi API, trả về raw response text.
   *
   * Xây dựng request body theo OpenAI Chat Completions format,
   * gửi qua Java HttpClient, parse JSON response.
   */
  private def callApi(prompt: BenchmarkPrompt, temperature: Double): String = {
    val requestBody = buildRequestBody(prompt, temperature)

    val request = jhttp.HttpRequest.newBuilder()
      .uri(URI.create(s"${config.baseUrl}/chat/completions"))
      .header("Content-Type", "application/json")
      .header("Authorization", s"Bearer ${config.apiKey}")
      .timeout(java.time.Duration.ofSeconds(config.requestTimeoutSeconds))
      .POST(jhttp.HttpRequest.BodyPublishers.ofString(requestBody, StandardCharsets.UTF_8))
      .build()

    val response = httpClient.send(request, jhttp.HttpResponse.BodyHandlers.ofString())

    response.statusCode() match {
      case 200 =>
        parseResponseContent(response.body())
      case 429 =>
        throw RateLimitException(s"Rate limited (HTTP 429). Body: ${response.body().take(200)}")
      case code if code >= 500 =>
        throw TransientException(s"Server error (HTTP $code). Body: ${response.body().take(200)}")
      case code =>
        throw new LLMException(s"Client error (HTTP $code): ${response.body().take(500)}")
    }
  }

  /**
   * Xây dựng request body theo OpenAI Chat Completions format.
   * Dùng string interpolation thay vì JSON library để tránh thêm dependency.
   */
  private def buildRequestBody(prompt: BenchmarkPrompt, temperature: Double): String = {
    val escapedSystem = escapeJsonString(prompt.systemMessage)
    val escapedUser   = escapeJsonString(prompt.userMessage)

    s"""{
       |  "model": "${config.model}",
       |  "temperature": $temperature,
       |  "max_tokens": ${config.maxTokens},
       |  "messages": [
       |    {"role": "system", "content": "$escapedSystem"},
       |    {"role": "user",   "content": "$escapedUser"}
       |  ]
       |}""".stripMargin
  }

  /**
   * Parse JSON response và trích xuất content của message đầu tiên.
   *
   * Response format:
   * {{{
   * {"choices": [{"message": {"content": "..."}}]}
   * }}}
   */
  private def parseResponseContent(responseBody: String): String = {
    // Regex đơn giản để trích xuất content, tránh thêm JSON library
    val contentPattern = """"content"\s*:\s*"((?:[^"\\]|\\.)*)"""".r

    contentPattern.findFirstMatchIn(responseBody) match {
      case Some(m) => unescapeJsonString(m.group(1))
      case None =>
        throw new LLMException(
          s"Cannot parse LLM response. Body preview: ${responseBody.take(300)}"
        )
    }
  }

  /**
   * Trích xuất Scala code từ markdown response.
   *
   * LLM thường trả về code trong code block:
   * {{{
   * ```scala
   * // code here
   * ```
   * }}}
   *
   * Nếu không có code block, trả về toàn bộ response (assume là raw code).
   */
  private def extractCode(rawResponse: String): String = {
    // Match ```scala ... ``` hoặc ``` ... ```
    val scalaBlockPattern = """```(?:scala)?\s*\n([\s\S]*?)\n```""".r

    scalaBlockPattern.findFirstMatchIn(rawResponse) match {
      case Some(m) => m.group(1).trim
      case None    => rawResponse.trim  // Assume toàn bộ là code
    }
  }

  /** Escape các ký tự đặc biệt trong JSON string. */
  private def escapeJsonString(s: String): String =
    s.replace("\\", "\\\\")
     .replace("\"", "\\\"")
     .replace("\n", "\\n")
     .replace("\r", "\\r")
     .replace("\t", "\\t")

  /** Unescape JSON string escapes. */
  private def unescapeJsonString(s: String): String =
    s.replace("\\n", "\n")
     .replace("\\r", "\r")
     .replace("\\t", "\t")
     .replace("\\\"", "\"")
     .replace("\\\\", "\\")
}

// ─────────────────────────────────────────────────────────────────────────────
// Config
// ─────────────────────────────────────────────────────────────────────────────

/**
 * Cấu hình cho LLMClient.
 *
 * @param apiKey                 API key cho LLM provider
 * @param model                  Tên model (vd: "gpt-4o", "claude-3-5-sonnet-20241022")
 * @param baseUrl                Base URL của API (vd: "https://api.openai.com/v1")
 * @param maxTokens              Giới hạn số token trong response
 * @param maxRetries             Số lần retry tối đa
 * @param initialRetryDelayMs    Thời gian đợi ban đầu trước retry (ms)
 * @param maxRetryDelayMs        Thời gian đợi tối đa giữa các retry (ms)
 * @param rateLimitWaitMs        Thời gian đợi khi bị rate limit (ms)
 * @param connectTimeoutSeconds  Timeout kết nối TCP (giây)
 * @param requestTimeoutSeconds  Timeout cho toàn bộ request (giây)
 */
case class LLMClientConfig(
  apiKey: String,
  model: String,
  baseUrl: String = "https://api.openai.com/v1",
  maxTokens: Int = 2048,
  maxRetries: Int = 3,
  initialRetryDelayMs: Long = 1000L,
  maxRetryDelayMs: Long = 30000L,
  rateLimitWaitMs: Long = 60000L,
  connectTimeoutSeconds: Int = 10,
  requestTimeoutSeconds: Int = 60
)

/** Factory methods cho LLMClientConfig. */
object LLMClientConfig {

  /**
   * Đọc cấu hình từ application.conf.
   *
   * Cần có section trong application.conf:
   * {{{
   * llm {
   *   api_key  = ${?OPENAI_API_KEY}
   *   model    = "gpt-4o"
   *   base_url = "https://api.openai.com/v1"
   *   max_tokens = 2048
   * }
   * }}}
   */
  def fromConfig(config: Config = ConfigFactory.load()): LLMClientConfig = {
    val llmConfig = config.getConfig("llm")
    LLMClientConfig(
      apiKey   = llmConfig.getString("api_key"),
      model    = llmConfig.getString("model"),
      baseUrl  = if (llmConfig.hasPath("base_url")) llmConfig.getString("base_url")
                 else "https://api.openai.com/v1",
      maxTokens = if (llmConfig.hasPath("max_tokens")) llmConfig.getInt("max_tokens")
                  else 2048
    )
  }

  /** Config cho OpenAI GPT-4o. */
  def openAI(apiKey: String, model: String = "gpt-4o"): LLMClientConfig =
    LLMClientConfig(apiKey = apiKey, model = model)

  /** Config cho Anthropic Claude (qua OpenAI-compatible endpoint). */
  def anthropic(apiKey: String, model: String = "claude-3-5-sonnet-20241022"): LLMClientConfig =
    LLMClientConfig(
      apiKey  = apiKey,
      model   = model,
      baseUrl = "https://api.anthropic.com/v1"
    )

  /** Config cho local Ollama server. */
  def ollama(model: String = "codellama", port: Int = 11434): LLMClientConfig =
    LLMClientConfig(
      apiKey  = "ollama",   // Ollama không cần API key thật
      model   = model,
      baseUrl = s"http://localhost:$port/v1"
    )
}

// ─────────────────────────────────────────────────────────────────────────────
// Exceptions
// ─────────────────────────────────────────────────────────────────────────────

/** Exception chung cho các lỗi LLM API. */
class LLMException(message: String, cause: Throwable = null)
  extends RuntimeException(message, cause)

/** Exception cho lỗi tạm thời có thể retry (5xx, network). */
case class TransientException(message: String)
  extends RuntimeException(message)

/** Exception khi bị rate limit (HTTP 429). */
case class RateLimitException(message: String)
  extends RuntimeException(message)

// ─────────────────────────────────────────────────────────────────────────────
// Companion
// ─────────────────────────────────────────────────────────────────────────────

/** Companion object với factory methods. */
object LLMClient {

  /**
   * Tạo LLMClient từ application.conf.
   */
  def fromConfig(): LLMClient =
    new LLMClient(LLMClientConfig.fromConfig())

  /**
   * Tạo LLMClient từ environment variables.
   *
   * Đọc: OPENAI_API_KEY, OPENAI_MODEL, OPENAI_BASE_URL
   */
  /**
   * Tạo LLMClient từ environment variables.
   *
   * Đọc: OPENAI_API_KEY, OPENAI_MODEL, OPENAI_BASE_URL
   */
  def fromEnv(): LLMClient = {
    val apiKey  = sys.env.getOrElse("OPENAI_API_KEY",
      throw new LLMException("OPENAI_API_KEY environment variable not set"))
    val model   = sys.env.getOrElse("OPENAI_MODEL", "gpt-4o")
    val baseUrl = sys.env.getOrElse("OPENAI_BASE_URL", "https://api.openai.com/v1")

    new LLMClient(LLMClientConfig(apiKey = apiKey, model = model, baseUrl = baseUrl))
  }

  /**
   * Tạo MockLLMClient với code response tùy chỉnh (hỗ trợ testing / offline mode).
   */
  def mock(responseCode: String): LLMClient = new MockLLMClient(responseCode)

  /**
   * Tạo MockLLMClient sử dụng reference logic từ một [[scalacodebench.tasks.LogicTemplate]].
   */
  def mockFromTemplate(template: scalacodebench.tasks.LogicTemplate): LLMClient = {
    new MockLLMClient(s"// Reference solution for ${template.id}\n// Automatically mock generated")
  }
}

/**
 * Mock LLMClient phục vụ cho việc testing và chạy offline không cần API key.
 *
 * @param mockResponse Code mẫu sẽ được trả về khi gọi generateCode
 */
class MockLLMClient(val mockResponse: String)
  extends LLMClient(LLMClientConfig(apiKey = "mock-key", model = "mock-model")) {

  override def generateCode(prompt: BenchmarkPrompt, temperature: Double = 0.2): String = {
    println("[MockLLMClient] Returning mock response code...")
    mockResponse
  }
}
