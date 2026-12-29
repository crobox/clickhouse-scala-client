import sbt.*

object Build {

  val PekkoVersion     = "2.1.0"
  val PekkoHttpVersion = "2.0.1"

  val scalaTest = "org.scalatest" %% "scalatest"       % "3.2.20"
  val logback   = "ch.qos.logback" % "logback-classic" % "1.6.10"

  val testDependencies = Seq(scalaTest, logback)
}
