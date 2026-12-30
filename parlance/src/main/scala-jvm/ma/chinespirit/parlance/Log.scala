package ma.chinespirit.parlance

private[parlance] object Level:
  export java.lang.System.Logger.Level.{TRACE, DEBUG, WARNING}

private[parlance] val Log = System.getLogger("ma.chinespirit.parlance")
