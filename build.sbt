ThisBuild / scalaVersion := "2.12.18"

ThisBuild / version := "1.0.0"

ThisBuild / organization := "ids"

lazy val sparkVersion = "3.5.0"

lazy val kafkaVersion = "3.5.0"

lazy val root = (project in file("."))
  .settings(

    name := "Real-Time-IDS",

    libraryDependencies ++= Seq(

      // Apache Spark

      "org.apache.spark" %% "spark-core" % sparkVersion,

      "org.apache.spark" %% "spark-sql" % sparkVersion,

      "org.apache.spark" %% "spark-mllib" % sparkVersion,

      "org.apache.spark" %% "spark-graphx" % sparkVersion,

      // Spark Structured Streaming - Kafka

      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,

      // Kafka Producer and Consumer

      "org.apache.kafka" % "kafka-clients" % kafkaVersion,

      // JSON serialization

      "com.fasterxml.jackson.module" %% "jackson-module-scala" % "2.15.2",

      // Automated tests

      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),

    Compile / run / fork := true,

    Test / fork := true,

    Test / parallelExecution := false,

    javaOptions ++= Seq(

      "-Xms512m",

      "-Xmx2g",

      "-XX:+UnlockExperimentalVMOptions",

      "-XX:-UseJVMCICompiler",

      "-Dfile.encoding=UTF-8"
    )
  )
