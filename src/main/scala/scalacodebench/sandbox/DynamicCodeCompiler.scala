package scalacodebench.sandbox

import org.apache.spark.sql.DataFrame
import scala.reflect.runtime.universe
import scala.tools.reflect._
import scala.util.Try

/**
 * Bộ biên dịch mã nguồn Scala động trong thời gian thực (Runtime Dynamic Compiler).
 *
 * Nhận vào chuỗi văn bản code Scala/Spark thô do LLM sinh ra (thông qua prompt)
 * và biên dịch thành hàm `DataFrame => DataFrame` có thể thực thi được.
 *
 * '''Tính năng:'''
 *  - Loại bỏ các ký tự bọc Markdown (` ```scala ... ``` `)
 *  - Nạp sẵn các thư viện chuẩn Spark (`org.apache.spark.sql.functions._`)
 *  - Bắt lỗi cú pháp hoặc lỗi biên dịch và trả về `Try` an toàn
 */
object DynamicCodeCompiler {

  private lazy val cm = universe.runtimeMirror(getClass.getClassLoader)
  private lazy val tb = cm.mkToolBox()

  /**
   * Biên dịch chuỗi mã nguồn Scala do LLM sinh ra thành hàm `DataFrame => DataFrame`.
   *
   * @param codeString Mã nguồn Scala thô (đã hoặc chưa bọc markdown)
   * @return `Try[DataFrame => DataFrame]`
   */
  def compile(codeString: String): Try[DataFrame => DataFrame] = Try {
    val cleanCode = stripMarkdownWrapper(codeString)

    val wrappedCode =
      s"""
         |import org.apache.spark.sql.DataFrame
         |import org.apache.spark.sql.functions._
         |
         |val func: DataFrame => DataFrame = (inputDF: DataFrame) => {
         |  $cleanCode
         |}
         |func
       """.stripMargin

    val tree = tb.parse(wrappedCode)
    tb.eval(tree).asInstanceOf[DataFrame => DataFrame]
  }

  /**
   * Loại bỏ ký tự bọc Markdown code block nếu có.
   */
  private def stripMarkdownWrapper(raw: String): String = {
    val trimmed = raw.trim
    val scalaBlock = """```(?:scala)?\s*\n([\s\S]*?)\n```""".r
    scalaBlock.findFirstMatchIn(trimmed) match {
      case Some(m) => m.group(1).trim
      case None    => trimmed.stripPrefix("```scala").stripPrefix("```").stripSuffix("```").trim
    }
  }
}
