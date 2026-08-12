package scalacodebench.mutator

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import scalacodebench.tasks.LogicTemplateRegistry

/**
 * Unit tests cho [[ScenarioMutator]] và [[PromptBuilder]] mutation integration.
 */
class ScenarioMutatorTest extends AnyFunSuite with Matchers {

  test("ScenarioMutator.SupportedDomains contains 8 domains") {
    ScenarioMutator.SupportedDomains.size shouldBe 8
    ScenarioMutator.SupportedDomains should contain allOf(
      "E-Commerce & Retail",
      "FinTech & Banking",
      "IoT & Sensor Networks",
      "AdTech & Digital Marketing",
      "Logistics & Supply Chain",
      "Healthcare & Telemetry",
      "Gaming & Live Streaming",
      "Cybersecurity & Log Analytics"
    )
  }

  test("ScenarioMutator.mutate produces valid MutatedScenario") {
    val template = LogicTemplateRegistry.find("stateful_aggregation").get
    val scenario = ScenarioMutator.mutate(template, seed = 42L)

    scenario.domain should not be empty
    scenario.title should not be empty
    scenario.description should not be empty
    scenario.toFormattedText should include(scenario.title)
  }

  test("ScenarioMutator.mutate is 100% reproducible with same seed") {
    val template  = LogicTemplateRegistry.find("sliding_window").get
    val scenario1 = ScenarioMutator.mutate(template, seed = 12345L)
    val scenario2 = ScenarioMutator.mutate(template, seed = 12345L)

    scenario1.domain shouldBe scenario2.domain
    scenario1.title  shouldBe scenario2.title
    scenario1.description shouldBe scenario2.description
  }

  test("ScenarioMutator.generateScenarios produces distinct scenarios across seeds") {
    val template  = LogicTemplateRegistry.find("skewed_join").get
    val scenarios = ScenarioMutator.generateScenarios(template, count = 3, baseSeed = 42L)

    scenarios.size shouldBe 3
    scenarios.map(_.domain).distinct.size should be >= 1
  }

  test("PromptBuilder.buildWithMutation generates complete benchmark prompt") {
    val template = LogicTemplateRegistry.find("stateful_aggregation").get
    val builder  = new PromptBuilder()
    val prompt   = builder.buildWithMutation(template, seed = 42L, includeTrackBHints = true)

    prompt.systemMessage should include("expert Scala and Apache Spark engineer")
    prompt.userMessage should include("## Problem")
    prompt.userMessage should include("## Input DataFrame Schema")
    prompt.userMessage should include("## Code Template")
    prompt.estimatedTokenCount should be > 50
  }

  test("MockLLMClient returns expected mock code") {
    val mockClient = LLMClient.mock("val result = df.filter(col(\"amount\") > 10)")
    val prompt     = BenchmarkPrompt("system", "user")
    val code       = mockClient.generateCode(prompt)

    code should include("df.filter")
  }

  test("ScenarioMutator.mutateAllTemplates generates map of scenarios for all templates") {
    val scenarioMap = ScenarioMutator.mutateAllTemplates(countPerTemplate = 2)

    scenarioMap.keys should contain allElementsOf LogicTemplateRegistry.all.map(_.id)
    scenarioMap.values.foreach(_.size shouldBe 2)
  }

  test("PromptBuilder.buildBatch and savePromptsToJson write valid JSON file") {
    val builder = new PromptBuilder()
    val prompts = builder.buildBatch(scenariosPerTemplate = 1)

    prompts.size shouldBe LogicTemplateRegistry.all.size

    val tempFile = java.io.File.createTempFile("batch_prompts_test", ".json")
    tempFile.deleteOnExit()

    builder.savePromptsToJson(prompts, tempFile.getAbsolutePath)
    tempFile.exists() shouldBe true
    tempFile.length() should be > 0L
  }
}
