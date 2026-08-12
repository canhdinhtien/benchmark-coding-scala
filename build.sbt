name := "ScalaCodeBench"
organization := "com.scalacodebench"
version := "0.1.0"

scalaVersion := "2.12.18"

val sparkVersion = "3.5.0"

// "provided" cho assembly/production (Spark cluster cung cấp)
// "compile" để chạy được qua `sbt run` và test local
val sparkScope = "compile"

libraryDependencies ++= Seq(
  // Apache Spark
  "org.apache.spark" %% "spark-core" % sparkVersion % sparkScope,
  "org.apache.spark" %% "spark-sql"  % sparkVersion % sparkScope,

  "org.scala-lang" % "scala-compiler" % "2.12.18",

  "org.scalacheck" %% "scalacheck" % "1.17.0",

  "com.typesafe" % "config" % "1.4.3",

  "org.scalatest" %% "scalatest" % "3.2.18" % Test
)

val sparkJavaOptions = Seq(
  "-Dlog4j.configuration=log4j.properties",
  "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.text=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "--add-opens=java.desktop/java.awt.font=ALL-UNNAMED"
)

run / javaOptions ++= sparkJavaOptions
run / fork := true

Test / fork := true
Test / javaOptions ++= sparkJavaOptions

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) => MergeStrategy.discard
  case x                             => MergeStrategy.first
}