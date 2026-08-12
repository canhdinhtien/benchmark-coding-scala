package scalacodebench.tasks.templates

import scalacodebench.generator.{DataPhenomena, DataSpecification, FieldSpec}
import scalacodebench.tasks._

/**
 * Template Example 002: IoT Sensor Window Analytics (Streaming-style Batch).
 *
 * Ví dụ cụ thể của [[SlidingWindowTemplate]] với context IoT.
 * Dữ liệu có Late Events cao (25%) và out-of-order events.
 */
object ExampleTemplate002 {

  val template: LogicTemplate = SlidingWindowTemplate(
    defaultDataSpec = DataSpecification(
      name = "iot_window_example",
      description = "IoT sensor readings with late events for window aggregation testing",
      fields = List(
        FieldSpec.uuid("sensor_id"),
        FieldSpec.skewed("region", Map(
          "NORTH" -> 40.0,
          "SOUTH" -> 30.0,
          "EAST"  -> 20.0,
          "WEST"  -> 10.0
        )),
        FieldSpec.bounded("temperature", -10.0, 60.0),
        FieldSpec.bounded("humidity", 10.0, 95.0),
        FieldSpec.eventTime("event_time", lateEventRate = 0.25),
        FieldSpec.nullable("battery_level", nullRate = 0.20)
      ),
      phenomena = DataPhenomena(
        skewFactor = 0.40,
        lateEventRate = 0.25,
        nullRate = 0.20,
        outOfOrderEvents = true
      ),
      rowCount = 100000,
      randomSeed = 99999L
    )
  )

  val scenarioDescription: String =
    """You are processing data from an IoT sensor network deployed across multiple regions.
      |Compute the average temperature and total readings per region per hour.
      |Note that 25% of sensor readings may arrive late due to network delays.""".stripMargin
}
