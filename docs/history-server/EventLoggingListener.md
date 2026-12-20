# EventLoggingListener { #eventlogginglistener }

`EventLoggingListener` 是一种 [SparkListener](../SparkListener.md)，为启用了事件日志（由配置属性 [spark.eventLog.enabled](../configuration-properties.md#spark.eventLog.enabled) 控制）的 Spark 应用程序[写出 JSON 编码的事件](#logEvent)。

`EventLoggingListener` 支持自定义[配置属性](configuration-properties.md#EventLoggingListener)。

`EventLoggingListener` 把日志文件写到配置属性 [spark.eventLog.dir](configuration-properties.md#spark.eventLog.dir) 指定的目录中。

## 创建实例 { #creating-instance }

创建 `EventLoggingListener` 需要以下参数：

* <span id="appId"> 应用程序 ID
* <span id="appAttemptId"> 应用程序尝试 ID
* <span id="logBaseDir"> 日志目录
* <span id="sparkConf"> [SparkConf](../SparkConf.md)
* <span id="hadoopConf"> Hadoop [Configuration]({{ hadoop.api }}/org/apache/hadoop/conf/Configuration.html)

在启用 [spark.eventLog.enabled](configuration-properties.md#spark.eventLog.enabled) 的情况下，[创建](../SparkContext-creating-instance-internals.md#_eventLogger) `SparkContext` 时会创建 `EventLoggingListener`。

## <span id="logWriter"> EventLogFileWriter { #eventlogfilewriter }

```scala
logWriter: EventLogFileWriter
```

[创建](#creating-instance)时，`EventLoggingListener` 会创建一个 [EventLogFileWriter](EventLogFileWriter.md)。

!!! note
    [创建 EventLoggingListener](#creating-instance) 时的所有参数都会传给 `EventLogFileWriter`。

[启动](#start) `EventLoggingListener` 时，会[启动](EventLogFileWriter.md#start) `EventLogFileWriter`。

[停止](#stop) `EventLoggingListener` 时，会[停止](EventLogFileWriter.md#stop) `EventLogFileWriter`。

调用 `EventLoggingListener` 的 [start](#start) 以及请求它[记录事件](#logEvent)时，会调用 `EventLogFileWriter` 的 [writeEvent](EventLogFileWriter.md#writeEvent)。

## <span id="start"> 启动 EventLoggingListener { #starting-eventlogginglistener }

```scala
start(): Unit
```

`start` 调用 [EventLogFileWriter](#logWriter) 的 [start](EventLogFileWriter.md#start)，然后执行 [initEventLog](#initEventLog)。

### <span id="initEventLog"> initEventLog { #initeventlog }

```scala
initEventLog(): Unit
```

`initEventLog`……FIXME

## <span id="logEvent"> 记录事件 { #logging-event }

```scala
logEvent(
  event: SparkListenerEvent,
  flushLogger: Boolean = false): Unit
```

`logEvent` 以 JSON 格式持久化给定的 [SparkListenerEvent](../SparkListenerEvent.md)。

`logEvent` [把事件转换为 JSON 格式](JsonProtocol.md#sparkEventToJson)，并请求 [EventLogFileWriter](#logWriter) [写出](#writeEvent)。

## <span id="stop"> 停止 EventLoggingListener { #stopping-eventlogginglistener }

```scala
stop(): Unit
```

`stop` 调用 [EventLogFileWriter](#logWriter) 的 [stop](EventLogFileWriter.md#stop)。

调用 `SparkContext` 的 [stop](../SparkContext.md#stop) 时，会使用 `stop`。

## <span id="inprogress-extension"><span id="IN_PROGRESS"> inprogress 文件扩展名 { #inprogress-file-extension }

对于活动 Spark 应用程序正在写入的事件日志文件，`EventLoggingListener` 使用文件扩展名 **.inprogress**。

## 日志 { #logging }

为 `org.apache.spark.scheduler.EventLoggingListener` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.scheduler.EventLoggingListener=ALL
```

参见[日志](../spark-logging.md)。
