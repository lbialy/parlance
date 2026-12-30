package ma.chinespirit.parlance

// Scala Native has no java.lang.System.Logger. Same default threshold as the JDK's System.Logger (INFO), to stderr;
// PARLANCE_LOG_LEVEL=TRACE|DEBUG|WARNING changes it.
private[parlance] enum Level(val severity: Int):
  case TRACE extends Level(400)
  case DEBUG extends Level(500)
  case WARNING extends Level(900)

private[parlance] object Log:
  private val threshold: Int =
    sys.env.get("PARLANCE_LOG_LEVEL").flatMap(n => Level.values.find(_.toString == n)).fold(800)(_.severity)
  def isLoggable(level: Level): Boolean = level.severity >= threshold
  def log(level: Level, msg: String): Unit =
    if isLoggable(level) then System.err.println(s"$level: $msg")
