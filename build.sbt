val http4sVersion = sys.props.getOrElse("http4s.version", "0.23.38")

ThisBuild / scalaVersion := "3.10.1"

lazy val root = (project in file("."))
  .settings(
    name := "keypool-0411-bug",
    libraryDependencies ++= Seq(
      // keypool comes in through ember-client
      "org.http4s"    %% "http4s-ember-client" % http4sVersion,
      "org.http4s"    %% "http4s-ember-server" % http4sVersion,
      "org.http4s"    %% "http4s-dsl"          % http4sVersion,
      "org.slf4j"      % "slf4j-simple"        % "2.0.20" % Test,
      "org.typelevel" %% "cats-effect-testkit" % "3.7.1" % Test,
      "org.scalameta" %% "munit"               % "1.3.6" % Test,
      "org.typelevel" %% "munit-cats-effect"   % "2.2.1" % Test
    ),
    Test / testOptions += Tests.Setup(() => println(s"http4s version: $http4sVersion"))
  )
