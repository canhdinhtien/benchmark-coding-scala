package scalacodebench.generator

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.BeforeAndAfterAll

/**
 * Unit tests cho [[DataSpecification]] và [[DatasetBuilder]].
 *
 * Kiểm tra:
 *  - DataSpecification helpers (hasSkew, hasLateEvents, withSeed...)
 *  - DatasetBuilder sinh đúng schema từ FieldSpec
 *  - DatasetBuilder sinh đúng số lượng rows
 *  - Reproducibility: cùng seed → cùng data
 *  - Diversity: seed khác → data khác
 *  - Pre-built specs tồn tại và hợp lệ
 *  - Skew distribution hoạt động đúng
 *  - Null generation đúng tỷ lệ
 */
class DataSpecificationTest extends AnyFunSuite with Matchers with BeforeAndAfterAll {

  private val spark: SparkSession = SparkSession.builder()
    .master("local[2]")
    .appName("DataSpecificationTest")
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
  // DataSpecification helpers
  // ─────────────────────────────────────────────────────────────────────────

  test("DataSpecification.fieldNames returns correct list") {
    val spec = DataSpecification.cleanData()
    spec.fieldNames shouldBe List("id", "category", "value", "quantity", "is_active")
  }

  test("DataSpecification.hasSkew: true when skewFactor > 0.5") {
    val skewed = DataSpecification.ecommerceTransactions()
    skewed.hasSkew shouldBe true

    val clean = DataSpecification.cleanData()
    clean.hasSkew shouldBe false
  }

  test("DataSpecification.hasLateEvents: true when lateEventRate > 0") {
    val withLate = DataSpecification.ecommerceTransactions()
    withLate.hasLateEvents shouldBe true

    val clean = DataSpecification.cleanData()
    clean.hasLateEvents shouldBe false
  }

  test("DataSpecification.hasNullHeavy: true when nullRate > 0.1") {
    val withNull = DataSpecification.ecommerceTransactions()
    withNull.hasNullHeavy shouldBe true

    val clean = DataSpecification.cleanData()
    clean.hasNullHeavy shouldBe false
  }

  test("DataSpecification.withSeed creates copy with new seed") {
    val spec     = DataSpecification.cleanData(seed = 42L)
    val newSpec  = spec.withSeed(999L)
    newSpec.randomSeed shouldBe 999L
    newSpec.name       shouldBe spec.name
    newSpec.fields     shouldBe spec.fields
  }

  test("DataSpecification.withRowCount creates copy with new row count") {
    val spec    = DataSpecification.cleanData(rowCount = 1000)
    val newSpec = spec.withRowCount(5000)
    newSpec.rowCount shouldBe 5000
    newSpec.name     shouldBe spec.name
  }

  test("DataSpecification.toPromptDescription contains field names") {
    val spec = DataSpecification.ecommerceTransactions(rowCount = 100)
    val desc = spec.toPromptDescription
    desc should include("transaction_id")
    desc should include("country")
    desc should include("amount")
    desc should include("Data Skew")
    desc should include("Late Events")
  }

  // ─────────────────────────────────────────────────────────────────────────
  // DatasetBuilder: schema
  // ─────────────────────────────────────────────────────────────────────────

  test("DatasetBuilder.build: produces correct schema from FieldSpec") {
    val spec = DataSpecification(
      name = "test",
      description = "test spec",
      fields = List(
        FieldSpec.uuid("id"),
        FieldSpec.bounded("amount", 0.0, 100.0),
        FieldSpec.boolean("is_active"),
        FieldSpec.nullable("notes", nullRate = 0.3)
      ),
      rowCount = 10,
      randomSeed = 42L
    )

    val df     = new DatasetBuilder(spark).build(spec)
    val schema = df.schema

    schema.fieldNames.toSet shouldBe Set("id", "amount", "is_active", "notes")
    schema("id").dataType     shouldBe StringType
    schema("amount").dataType shouldBe DoubleType
    schema("is_active").dataType shouldBe BooleanType
    schema("notes").dataType  shouldBe StringType
    schema("notes").nullable  shouldBe true
  }

  test("DatasetBuilder.build: produces correct row count") {
    val spec = DataSpecification.cleanData(rowCount = 1000)
    val df   = new DatasetBuilder(spark).build(spec)
    df.count() shouldBe 1000L
  }

  test("DatasetBuilder.build: row count for large spec") {
    val spec = DataSpecification.ecommerceTransactions(rowCount = 5000)
    val df   = new DatasetBuilder(spark).build(spec)
    df.count() shouldBe 5000L
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Reproducibility
  // ─────────────────────────────────────────────────────────────────────────

  test("DatasetBuilder.build: same seed produces identical data") {
    val spec    = DataSpecification.cleanData(rowCount = 100, seed = 42L)
    val builder = new DatasetBuilder(spark)
    val df1     = builder.build(spec)
    val df2     = builder.build(spec)

    // Cùng seed phải tạo ra cùng rows
    val diff = df1.exceptAll(df2).count()
    diff shouldBe 0L
  }

  test("DatasetBuilder.build: different seeds produce different data") {
    val spec1 = DataSpecification.cleanData(rowCount = 100, seed = 42L)
    val spec2 = spec1.withSeed(999L)

    val builder = new DatasetBuilder(spark)
    val df1     = builder.build(spec1)
    val df2     = builder.build(spec2)

    // Seed khác nhau nên data sẽ khác (với xác suất gần như 100%)
    val diff = df1.exceptAll(df2).count()
    diff should be > 0L
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Distribution correctness
  // ─────────────────────────────────────────────────────────────────────────

  test("DatasetBuilder: SkewedStringFieldSpec produces skewed distribution") {
    val spec = DataSpecification(
      name = "skew_test",
      description = "skew test",
      fields = List(
        FieldSpec.skewed("country", Map("US" -> 80.0, "IN" -> 10.0, "UK" -> 10.0))
      ),
      rowCount = 10000,
      randomSeed = 42L
    )

    val df = new DatasetBuilder(spark).build(spec)
    val counts = df.groupBy("country").count().collect()
      .map(r => r.getString(0) -> r.getLong(1)).toMap

    // US phải chiếm ~80%, với tolerance 10%
    val usCount = counts.getOrElse("US", 0L)
    val totalCount = counts.values.sum
    val usFraction = usCount.toDouble / totalCount.toDouble

    usFraction shouldBe 0.80 +- 0.10
  }

  test("DatasetBuilder: NullableStringFieldSpec produces ~expected null rate") {
    val expectedNullRate = 0.3
    val spec = DataSpecification(
      name = "null_test",
      description = "null test",
      fields = List(
        FieldSpec.nullable("optional_field", expectedNullRate)
      ),
      rowCount = 10000,
      randomSeed = 42L
    )

    val df        = new DatasetBuilder(spark).build(spec)
    val nullCount = df.filter(df("optional_field").isNull).count()
    val nullRate  = nullCount.toDouble / 10000.0

    nullRate shouldBe expectedNullRate +- 0.05  // tolerance 5%
  }

  test("DatasetBuilder: EnumFieldSpec only produces values from enum list") {
    val enumValues = List("PENDING", "COMPLETED", "FAILED")
    val spec = DataSpecification(
      name = "enum_test",
      description = "enum test",
      fields = List(FieldSpec.enum("status", enumValues)),
      rowCount = 1000,
      randomSeed = 42L
    )

    val df = new DatasetBuilder(spark).build(spec)
    val distinctValues = df.select("status").distinct().collect()
      .map(_.getString(0)).toSet

    distinctValues.subsetOf(enumValues.toSet) shouldBe true
  }

  test("DatasetBuilder: BoundedDoubleFieldSpec produces values within range") {
    val spec = DataSpecification(
      name = "range_test",
      description = "range test",
      fields = List(FieldSpec.bounded("amount", 10.0, 500.0)),
      rowCount = 1000,
      randomSeed = 42L
    )

    val df = new DatasetBuilder(spark).build(spec)
    import spark.implicits._
    val values = df.select("amount").as[Double].collect()

    all(values) should (be >= 10.0 and be <= 500.0)
  }

  test("DatasetBuilder: BoundedIntFieldSpec produces values within range") {
    val spec = DataSpecification(
      name = "int_test",
      description = "int test",
      fields = List(FieldSpec.boundedInt("page_depth", 1, 10)),
      rowCount = 500,
      randomSeed = 42L
    )
    val df = new DatasetBuilder(spark).build(spec)
    import spark.implicits._
    val values = df.select("page_depth").as[Int].collect()
    all(values) should (be >= 1 and be <= 10)
  }

  test("DatasetBuilder: DateFieldSpec produces valid date values") {
    val spec = DataSpecification(
      name = "date_test",
      description = "date test",
      fields = List(FieldSpec.date("effective_date", 2022, 2024)),
      rowCount = 100,
      randomSeed = 42L
    )
    val df = new DatasetBuilder(spark).build(spec)
    df.schema("effective_date").dataType shouldBe DateType
    df.count() shouldBe 100L
  }

  test("DatasetBuilder: JsonStringFieldSpec produces valid JSON formatted string") {
    val spec = DataSpecification(
      name = "json_test",
      description = "json test",
      fields = List(FieldSpec.json("info", List("ip", "os"))),
      rowCount = 50,
      randomSeed = 42L
    )
    val df = new DatasetBuilder(spark).build(spec)
    val sample = df.select("info").first().getString(0)
    sample should startWith("{")
    sample should include("ip")
    sample should include("os")
  }

  test("DatasetBuilder: ArrayStringFieldSpec produces ArrayType schema") {
    val spec = DataSpecification(
      name = "array_test",
      description = "array test",
      fields = List(FieldSpec.array("tags", List("t1", "t2", "t3"))),
      rowCount = 50,
      randomSeed = 42L
    )
    val df = new DatasetBuilder(spark).build(spec)
    df.schema("tags").dataType shouldBe ArrayType(StringType)
  }

  test("DatasetBuilder: outOfOrderEvents and schemaEvolution phenomena execution") {
    val spec = DataSpecification(
      name = "phenomena_test",
      description = "phenomena test",
      fields = List(
        FieldSpec.uuid("id"),
        FieldSpec.nullable("opt_col", 0.5)
      ),
      phenomena = DataPhenomena(
        schemaEvolution = true,
        outOfOrderEvents = true
      ),
      rowCount = 100,
      randomSeed = 42L
    )
    val df = new DatasetBuilder(spark).build(spec)
    df.count() shouldBe 100L
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Pre-built specs
  // ─────────────────────────────────────────────────────────────────────────

  test("DataSpecification.ecommerceTransactions: builds without error") {
    val spec = DataSpecification.ecommerceTransactions(rowCount = 500)
    val df   = new DatasetBuilder(spark).build(spec)
    df.count() shouldBe 500L
    df.schema.fieldNames should contain allOf("transaction_id", "country", "amount", "event_time")
  }

  test("DataSpecification.iotSensorReadings: builds without error") {
    val spec = DataSpecification.iotSensorReadings(rowCount = 500)
    val df   = new DatasetBuilder(spark).build(spec)
    df.count() shouldBe 500L
    df.schema.fieldNames should contain allOf("sensor_id", "region", "temperature")
  }

  test("DataSpecification.slowlyChangingDimensions: builds without error") {
    val spec = DataSpecification.slowlyChangingDimensions(rowCount = 300)
    val df   = new DatasetBuilder(spark).build(spec)
    df.count() shouldBe 300L
    df.schema.fieldNames should contain allOf("customer_id", "tier", "effective_date", "contact_info")
  }

  test("DataSpecification.financialTransactions: builds without error") {
    val spec = DataSpecification.financialTransactions(rowCount = 400)
    val df   = new DatasetBuilder(spark).build(spec)
    df.count() shouldBe 400L
    df.schema.fieldNames should contain allOf("transfer_id", "source_account", "amount", "risk_tags")
  }

  test("DataSpecification.streamingSessionData: builds without error") {
    val spec = DataSpecification.streamingSessionData(rowCount = 350)
    val df   = new DatasetBuilder(spark).build(spec)
    df.count() shouldBe 350L
    df.schema.fieldNames should contain allOf("session_id", "user_id", "action", "page_depth")
  }

  test("DataSpecification.cleanData: has no phenomena") {
    val spec = DataSpecification.cleanData()
    spec.phenomena.skewFactor   shouldBe 0.0
    spec.phenomena.lateEventRate shouldBe 0.0
    spec.phenomena.nullRate      shouldBe 0.0
  }

  // ─────────────────────────────────────────────────────────────────────────
  // FieldSpec factories & Export helpers
  // ─────────────────────────────────────────────────────────────────────────

  test("FieldSpec.uuid: creates non-nullable UuidFieldSpec") {
    val f = FieldSpec.uuid("id")
    f.name     shouldBe "id"
    f.nullable shouldBe false
  }

  test("FieldSpec.eventTime: sets lateEventRate correctly") {
    val f = FieldSpec.eventTime("ts", lateEventRate = 0.15)
    f.asInstanceOf[EventTimeFieldSpec].lateEventRate shouldBe 0.15
  }

  test("FieldSpec.nullable: sets nullRate correctly") {
    val f = FieldSpec.nullable("col", nullRate = 0.4)
    f.asInstanceOf[NullableStringFieldSpec].nullRate shouldBe 0.4
    f.nullable shouldBe true
  }

  test("DatasetBuilder.writeDataFrameAsJson exports JSON file") {
    val spec = DataSpecification.cleanData(rowCount = 10)
    val df   = new DatasetBuilder(spark).build(spec)
    val tempFile = java.io.File.createTempFile("json_export_test", ".json")
    tempFile.deleteOnExit()

    DatasetBuilder.writeDataFrameAsJson(df, tempFile.getAbsolutePath)
    tempFile.exists() shouldBe true
    tempFile.length() should be > 0L
  }
}
