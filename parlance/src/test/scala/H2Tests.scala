import ma.chinespirit.parlance.*
import munit.FunSuite
import org.h2.jdbcx.JdbcDataSource
import shared.*

import java.nio.file.{Files, Path}
import scala.util.Using
import scala.util.Using.Manager

class H2Tests extends FunSuite:

  sharedTests(this, xa)
  sharedMutationTests(this, xa)
  sharedPartialJoinTests(this, xa)
  sharedReturningMutationTests(this, xa)
  sharedMultiColReturningTests(this, xa)
  entityCreatorReturningTests(this, xa)

  lazy val h2DbPath = Files.createTempDirectory(null).toAbsolutePath

  def xa(): Transactor[H2] =
    val ds = JdbcDataSource()
    ds.setURL("jdbc:h2:" + h2DbPath)
    ds.setUser("sa")
    ds.setPassword("")
    val tableDDLs = Vector(
      "/h2/car.sql",
      "/h2/person.sql",
      "/h2/my-user.sql",
      "/h2/no-id.sql",
      "/h2/big-dec.sql",
      "/h2/my-time.sql"
    ).map(p => new String(getClass.getResourceAsStream(p).readAllBytes(), "UTF-8"))
    Manager(use =>
      val con = use(ds.getConnection)
      val stmt = use(con.createStatement)
      for ddl <- tableDDLs do stmt.execute(ddl)
    )
    Transactor(H2, ds)

end H2Tests
