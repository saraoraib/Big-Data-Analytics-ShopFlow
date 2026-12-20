ThisBuild / scalaVersion := "2.12.18"

name    := "shopflow"
version := "1.0"

val sparkVersion = "3.5.3"

// "provided" because spark-submit adds these jars when it runs
libraryDependencies ++= Seq(
  "org.apache.spark"  %% "spark-sql"             % sparkVersion % "provided",
  "org.apache.spark"  %% "spark-sql-kafka-0-10"  % sparkVersion % "provided",
  "org.mongodb.spark" %% "mongo-spark-connector" % "10.4.0"     % "provided"
)

// always the same jar name
Compile / packageBin / artifactPath := baseDirectory.value / "target" / "shopflow.jar"
