
ThisBuild / scalaVersion := "2.13.18"

ThisBuild / version := "1.0"

ThisBuild / organization := "com.fraud.detection"

lazy val root = (project in file("."))
  .settings(
    name := "payment-fraud-detection",

    libraryDependencies ++= Seq(

      // Apache Spark SQL
      "org.apache.spark" %% "spark-sql" % "4.2.0",

      // Spark Structured Streaming - Kafka
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.2.0",

      // DataStax Cassandra Java Driver
      "com.datastax.oss" % "java-driver-core" % "4.17.0"

    )
  )
