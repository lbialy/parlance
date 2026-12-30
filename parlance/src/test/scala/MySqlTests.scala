import ma.chinespirit.parlance.*
import ma.chinespirit.parlance.UUIDCodec.VarCharUUIDCodec
import com.dimafeng.testcontainers.MySQLContainer
import com.dimafeng.testcontainers.munit.fixtures.TestContainersFixtures
import com.mysql.cj.jdbc.MysqlDataSource
import munit.{AnyFixture, FunSuite, Location, Tag}
import org.testcontainers.utility.DockerImageName
import shared.*

import java.nio.file.{Files, Path}
import scala.util.Using
import scala.util.Using.Manager

class MySqlTests extends FunSuite, TestContainersFixtures:

  override def munitTestTransforms: List[TestTransform] =
    super.munitTestTransforms :+ new TestTransform(
      "Slow",
      test => test.withTags(test.tags + new Tag("Slow"))
    )

  sharedTests(this, xa)
  sharedMutationTests(this, xa)
  sharedPartialJoinTests(this, xa)

  val mySqlContainer = ForAllContainerFixture(
    MySQLContainer
      .Def(dockerImageName = DockerImageName.parse("mysql:8.0.32"))
      .createContainer()
  )

  override def munitFixtures: Seq[AnyFixture[?]] =
    super.munitFixtures :+ mySqlContainer

  def xa(): Transactor[MySQL] =
    val mySql = mySqlContainer()
    val ds = MysqlDataSource()
    ds.setURL(mySql.jdbcUrl)
    ds.setUser(mySql.username)
    ds.setPassword(mySql.password)
    ds.setAllowMultiQueries(true)
    ds.setServerTimezone("UTC")
    val tableDDLs = Vector(
      "/mysql/car.sql",
      "/mysql/person.sql",
      "/mysql/my-user.sql",
      "/mysql/no-id.sql",
      "/mysql/big-dec.sql",
      "/mysql/my-time.sql"
    ).map(p => new String(getClass.getResourceAsStream(p).readAllBytes(), "UTF-8"))
    Manager(use =>
      val con = use(ds.getConnection)
      val stmt = use(con.createStatement())
      for ddl <- tableDDLs do stmt.execute(ddl)
    ).get
    Transactor(MySQL, ds)
  end xa
end MySqlTests
