ThisBuild / scalaVersion := "3.3.8"

lazy val root = (project in file("."))
  .settings(
    name := "pipeline",

    semanticdbEnabled := true,
    scalacOptions += "-Wunused:imports",

    assembly / assemblyJarName := "prime-time-travelers.jar",
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      case PathList("META-INF", _*) => MergeStrategy.discard
      case "module-info.class" => MergeStrategy.discard
      case other => (assembly / assemblyMergeStrategy).value(other)
    },

    Test / parallelExecution := false,

    libraryDependencies ++= Seq(
      "com.typesafe.scala-logging" %% "scala-logging" % "3.9.6",
      "org.xerial" % "sqlite-jdbc" % "3.54.1.0",

      ("org.apache.spark" %% "spark-sql" % "4.1.4" % Provided).cross(CrossVersion.for3Use2_13),

      "org.scalameta" %% "munit" % "1.3.6" % Test,
      "org.testcontainers" % "testcontainers" % "2.0.5" % Test,
    )
  )
