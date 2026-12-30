// The part of testcontainers-scala the PostgreSQL suites use. Each "container" is a new, empty database in one real
// server (PARLANCE_PG_HOST/PORT/USER/PASSWORD), so suites are isolated from each other as with one container each.
package com.dimafeng.testcontainers:
  import org.testcontainers.utility.DockerImageName

  class PostgreSQLContainer private (val databaseName: String):
    private def env(n: String, d: String) = sys.env.getOrElse(s"PARLANCE_PG_$n", d)
    val username: String = env("USER", "test")
    val password: String = env("PASSWORD", "test")
    private def url(db: String) = s"jdbc:postgresql://${env("HOST", "localhost")}:${env("PORT", "5432")}/$db"
    def jdbcUrl: String = url(databaseName)
    def start(): Unit = admin(s"create database $databaseName")
    def stop(): Unit = admin(s"drop database $databaseName with (force)")
    private def admin(sql: String): Unit =
      val ds = org.postgresql.ds.PGSimpleDataSource()
      ds.setUrl(url("postgres")); ds.setUser(username); ds.setPassword(password)
      val con = ds.getConnection()
      try con.createStatement().execute(sql)
      finally con.close()

  object PostgreSQLContainer:
    case class Def(dockerImageName: DockerImageName):
      def createContainer(): PostgreSQLContainer =
        PostgreSQLContainer("t_" + java.util.UUID.randomUUID.toString.replace('-', '_'))
end testcontainers

package com.dimafeng.testcontainers.munit.fixtures:
  import com.dimafeng.testcontainers.PostgreSQLContainer

  trait TestContainersFixtures:
    self: _root_.munit.FunSuite =>
    class ForAllContainerFixture(container: PostgreSQLContainer) extends _root_.munit.Fixture[PostgreSQLContainer]("container"):
      def apply(): PostgreSQLContainer = container
      override def beforeAll(): Unit = container.start()
      override def afterAll(): Unit = container.stop()

package org.testcontainers.utility:
  case class DockerImageName(name: String)
  object DockerImageName:
    def parse(name: String): DockerImageName = DockerImageName(name)

package org.h2.jdbcx:
  import java.io.PrintWriter
  import java.sql.Connection

  /** Compile-time only: there is no H2 on Scala Native. */
  class JdbcDataSource extends javax.sql.DataSource:
    private def no = throw UnsupportedOperationException("H2 is not available on Scala Native")
    def setURL(s: String): Unit = ()
    def setUser(s: String): Unit = ()
    def setPassword(s: String): Unit = ()
    def getConnection(): Connection = no
    def getConnection(u: String, p: String): Connection = no
    def getLogWriter(): PrintWriter = no
    def setLogWriter(w: PrintWriter): Unit = no
    def setLoginTimeout(s: Int): Unit = no
    def getLoginTimeout(): Int = no
    def getParentLogger(): java.util.logging.Logger = no
    def unwrap[T](c: Class[T]): T = no
    def isWrapperFor(c: Class[?]): Boolean = no
