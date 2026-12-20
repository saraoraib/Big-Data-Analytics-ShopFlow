ThisBuild / scalaVersion := "2.12.18"

name    := "shopflow"
version := "1.0"

val sparkVersion = "3.5.3"

// "provided": the jars are supplied at run time by spark-submit (--packages),
// so `sbt package` produces a small jar with only our classes.
libraryDependencies ++= Seq(
  "org.apache.spark"  %% "spark-sql"             % sparkVersion % "provided",
  "org.apache.spark"  %% "spark-sql-kafka-0-10"  % sparkVersion % "provided",
  "org.mongodb.spark" %% "mongo-spark-connector" % "10.4.0"     % "provided"
)

// Fixed jar name so the README commands never change
Compile / packageBin / artifactPath := baseDirectory.value / "target" / "shopflow.jar"
