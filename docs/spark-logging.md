# Spark 日志 { #spark-logging }

Apache Spark 使用 [Apache Log4j 2](https://logging.apache.org/log4j/2.x/index.html) 记录日志。

## conf/log4j2.properties { #conflog4j2properties }

Spark 应用程序的默认日志配置位于 `conf/log4j2.properties`。

可以从 `conf/log4j2.properties.template` 这个模板开始配置。

## <span id="levels"> 日志级别 { #logging-levels }

有效的日志级别就是 [log4j 的 Level](https://logging.apache.org/log4j/2.x/log4j-api/apidocs/org/apache/logging/log4j/Level.html)（从最严格到最宽松）：

名称 | 说明
-----|-------------
 `OFF` | 不记录任何事件
 `FATAL` | 致命事件，会导致应用程序无法继续运行
 `ERROR` | 应用程序中的错误，有可能恢复
 `WARN` | 可能导致错误的事件
 `INFO` | 用于提供信息的事件
 `DEBUG` | 一般性的调试事件
 `TRACE` | 细粒度的调试消息，通常用于记录应用程序的执行流程
 `ALL` | 记录所有事件

日志级别的名称不区分大小写。

## 关闭日志 { #turn-logging-off }

下面这个 `conf/log4j2.properties` 示例会关闭 Apache Spark（以及 Apache Hadoop）的所有日志。

```text
# Set to debug or trace if log4j initialization fails
status = warn

# Name of the configuration
name = exploring-internals

# Console appender configuration
appender.console.type = Console
appender.console.name = consoleLogger
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %d{YYYY-MM-dd HH:mm:ss} [%t] %-5p %c:%L - %m%n
appender.console.target = SYSTEM_OUT

rootLogger.level = off
rootLogger.appenderRef.stdout.ref = consoleLogger

logger.spark.name = org.apache.spark
logger.spark.level = off

logger.hadoop.name = org.apache.hadoop
logger.hadoop.level = off
```

## <span id="setting-default-log-level"> 以编程方式设置默认日志级别 { #setting-default-log-level-programatically }

[以编程方式设置默认日志级别](SparkContext.md#setting-default-log-level)

## <span id="setting-log-levels-applications"> 在 Spark 应用程序中设置日志级别 { #setting-log-levels-in-spark-applications }

在独立的 Spark 应用程序中，或在 [Spark Shell](tools/spark-shell.md) 会话里，使用以下代码：

```text
import org.apache.log4j.{Level, Logger}

Logger.getLogger(classOf[RackResolver]).getLevel
Logger.getLogger("org").setLevel(Level.OFF)
```
