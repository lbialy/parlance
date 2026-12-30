ThisBuild / organization := "ma.chinespirit"
ThisBuild / versionScheme := Some("early-semver")
ThisBuild / scalaVersion := "3.8.2"
ThisBuild / scalacOptions ++= Seq("-deprecation")
ThisBuild / homepage := Some(url("https://github.com/lbialy/parlance"))
ThisBuild / licenses += (
  "Apache-2.0",
  url(
    "https://opensource.org/licenses/Apache-2.0"
  )
)
ThisBuild / scmInfo := Some(
  ScmInfo(
    url("https://github.com/lbialy/parlance"),
    "scm:git:git@github.com:lbialy/parlance.git",
    Some("scm:git:git@github.com:lbialy/parlance.git")
  )
)
ThisBuild / developers := List(
  Developer(
    id = "lbialy",
    name = "Lukasz Bialy",
    email = "lukasz@chinespirit.ma",
    url = url("https://chinespirit.ma")
  )
)
ThisBuild / publish / skip := true
ThisBuild / coverageExcludedPackages := ""
ThisBuild / coverageFailOnMinimum := false

addCommandAlias("fmt", "scalafmtAll")

val testcontainersVersion = "0.41.4"
val circeVersion = "0.14.10"
val munitVersion = "1.1.0"
val postgresDriverVersion = "42.7.4"

lazy val root = project
  .in(file("."))
  .aggregate(parlance, parlancePg, parlanceMigrate, parlanceExamples)

lazy val parlance = project
  .in(file("parlance"))
  .settings(
    Compile / unmanagedSourceDirectories += baseDirectory.value / "src" / "main" / "scala-jvm",
    Test / fork := true,
    publish / skip := false,
    libraryDependencies ++= Seq(
      "org.scalameta" %% "munit" % munitVersion % Test,
      "com.dimafeng" %% "testcontainers-scala-munit" % testcontainersVersion % Test,
      "com.dimafeng" %% "testcontainers-scala-postgresql" % testcontainersVersion % Test,
      "org.postgresql" % "postgresql" % postgresDriverVersion % Test,
      "com.dimafeng" %% "testcontainers-scala-mysql" % testcontainersVersion % Test,
      "com.mysql" % "mysql-connector-j" % "9.0.0" % Test,
      "com.h2database" % "h2" % "2.3.232" % Test,
      "com.dimafeng" %% "testcontainers-scala-oracle-xe" % testcontainersVersion % Test,
      "com.oracle.database.jdbc" % "ojdbc11" % "21.9.0.0" % Test,
      "com.dimafeng" %% "testcontainers-scala-clickhouse" % testcontainersVersion % Test,
      "com.clickhouse" % "clickhouse-jdbc" % "0.6.0" % Test classifier "http",
      "org.xerial" % "sqlite-jdbc" % "3.46.1.3" % Test
    )
  )

lazy val parlanceMigrate = project
  .in(file("parlance-migrate"))
  .dependsOn(parlance)
  .settings(
    name := "parlance-migrate",
    publish / skip := false,
    Test / fork := true,
    libraryDependencies ++= Seq(
      "org.scalameta" %% "munit" % munitVersion % Test,
      "com.h2database" % "h2" % "2.3.232" % Test
    )
  )

lazy val parlanceExamples = project
  .in(file("parlance-examples"))
  .dependsOn(parlance, parlancePg, parlanceMigrate)
  .settings(
    name := "parlance-examples",
    Test / fork := true,
    libraryDependencies ++= Seq(
      "org.scalameta" %% "munit" % munitVersion % Test,
      "com.dimafeng" %% "testcontainers-scala-munit" % testcontainersVersion % Test,
      "com.dimafeng" %% "testcontainers-scala-postgresql" % testcontainersVersion % Test,
      "org.postgresql" % "postgresql" % postgresDriverVersion % Test
    )
  )

lazy val parlancePg = project
  .in(file("parlance-pg"))
  .dependsOn(parlance)
  .settings(
    name := "parlance-pg",
    Test / fork := true,
    publish / skip := false,
    libraryDependencies ++= Seq(
      "org.postgresql" % "postgresql" % postgresDriverVersion % "provided",
      "org.scalameta" %% "munit" % munitVersion % Test,
      "com.dimafeng" %% "testcontainers-scala-munit" % testcontainersVersion % Test,
      "com.dimafeng" %% "testcontainers-scala-postgresql" % testcontainersVersion % Test,
      "io.circe" %% "circe-core" % circeVersion % Test,
      "io.circe" %% "circe-parser" % circeVersion % Test,
      "org.scala-lang.modules" %% "scala-xml" % "2.3.0" % Test
    )
  )

// ---- Scala Native: the same sources, with org.virtuslab::scala-native-pgjdbc as the PostgreSQL driver ----
val nativeJdbcVersion = "0.1.0"
val nativeMunitVersion = "1.3.7"

def nativeOf(module: String) = Seq(
  name := module,
  Compile / unmanagedSourceDirectories := {
    val main = (ThisBuild / baseDirectory).value / module / "src" / "main"
    Seq(main / "scala", main / "scala-native")
  },
  Compile / unmanagedResourceDirectories := Seq((ThisBuild / baseDirectory).value / module / "src" / "main" / "resources"),
  Test / unmanagedSourceDirectories := {
    val root = (ThisBuild / baseDirectory).value
    Seq(root / module / "src" / "test" / "scala", root / module / "src" / "test" / "scala-native", root / "native" / "testkit")
  },
  Test / unmanagedResourceDirectories := Seq((ThisBuild / baseDirectory).value / module / "src" / "test" / "resources"),
  libraryDependencies ++= Seq(
    "org.scalameta" %%% "munit" % nativeMunitVersion % Test,
    "org.virtuslab" %%% "scala-native-pgjdbc" % nativeJdbcVersion % Test
  ),
  // on macOS, Homebrew's OpenSSL is keg-only
  nativeConfig ~= { c =>
    val keg = file("/opt/homebrew/opt/openssl@3/lib")
    c.withEmbedResources(true).withLinkingOptions(c.linkingOptions ++ (if (keg.exists) Seq(s"-L$keg") else Nil))
  },
  Test / parallelExecution := false,
  // suites for databases with no Scala Native driver; the H2 ones share files with the PostgreSQL ones, so they
  // are compiled against a stub (native/testkit) and not run
  Test / unmanagedSources / excludeFilter := "MySqlTests.scala" || "OracleTests.scala" || "ClickHouseTests.scala" ||
    "SqliteTests.scala" || "H2Tests.scala" || "MyXml.scala" && new SimpleFileFilter(!_.getPath.contains("scala-native")),
  Test / testOptions += {
    val h2 = (Test / unmanagedSources).value
      .flatMap(f => """(?m)^class (\w+)[^\n]*QbH2TestBase""".r.findAllMatchIn(IO.read(f)).map(_.group(1)))
      .toSet ++ Set("MigratorTests", "VerifyTests").map("ma.chinespirit.parlance.migrate." + _)
    Tests.Filter(n => !h2(n))
  }
)

lazy val parlanceNative = project
  .in(file("native/parlance"))
  .enablePlugins(ScalaNativePlugin)
  .settings(nativeOf("parlance"))
  .settings(
    publish / skip := false,
    libraryDependencies ++= Seq(
      "org.virtuslab" %%% "scala-native-jdbc" % nativeJdbcVersion
    )
  )

lazy val parlancePgNative = project
  .in(file("native/parlance-pg"))
  .enablePlugins(ScalaNativePlugin)
  .dependsOn(parlanceNative)
  .settings(nativeOf("parlance-pg"))
  .settings(
    publish / skip := false,
    libraryDependencies ++= Seq(
      "org.virtuslab" %%% "scala-native-pgjdbc" % nativeJdbcVersion,
      "io.circe" %%% "circe-core" % "0.14.17" % Test,
      "io.circe" %%% "circe-parser" % "0.14.17" % Test,
      "org.scala-lang.modules" %%% "scala-xml" % "2.5.0" % Test
    )
  )

lazy val parlanceMigrateNative = project
  .in(file("native/parlance-migrate"))
  .enablePlugins(ScalaNativePlugin)
  .dependsOn(parlanceNative)
  .settings(nativeOf("parlance-migrate"))
  .settings(publish / skip := false)

lazy val parlanceExamplesNative = project
  .in(file("native/parlance-examples"))
  .enablePlugins(ScalaNativePlugin)
  .dependsOn(parlanceNative, parlancePgNative, parlanceMigrateNative)
  .settings(nativeOf("parlance-examples"))
