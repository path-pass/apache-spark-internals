# ExternalShuffleService { #externalshuffleservice }

`ExternalShuffleService` 是 Spark 的一项服务，可以提供 RDD 数据块和 shuffle 数据块。

`ExternalShuffleService` 管理 shuffle 输出文件，使 executor 可以访问这些文件。由于 shuffle 输出文件由该服务在 executor 之外管理，即使 executor 被杀死或宕机，对这些文件的访问也不会中断。这一点在启用 [Executor 动态分配](../dynamic-allocation/index.md)时尤其重要。

`ExternalShuffleService` 可以[从命令行启动](#launch)。

在 driver 和 executor 上，通过配置属性 [spark.shuffle.service.enabled](configuration-properties.md#spark.shuffle.service.enabled) 启用 `ExternalShuffleService`。

!!! note
    Spark on YARN 使用自定义的外部 shuffle 服务（`YarnShuffleService`）。

## <span id="launch"> 启动 ExternalShuffleService { #launching-externalshuffleservice }

可以使用 [spark-class](../tools/spark-class.md) 把 `ExternalShuffleService` 作为独立应用程序启动。

```text
spark-class org.apache.spark.deploy.ExternalShuffleService
```

### <span id="main"> main 入口 { #main-entry-point }

```scala
main(
  args: Array[String]): Unit
```

`main` 是 `ExternalShuffleService` 独立应用程序的入口。

`main` 会记录如下 INFO 日志：

```text
Started daemon with process name: [name]
```

`main` 为 `TERM`、`HUP`、`INT` 信号注册信号处理器。

`main` [加载默认的 Spark 属性](../Utils.md#loadDefaultSparkProperties)。

`main` 创建一个 `SecurityManager`。

`main` 显式地把 [spark.shuffle.service.enabled](configuration-properties.md#spark.shuffle.service.enabled) 设为 `true`（既然从命令行启动这个服务，自然是要用它）。

`main` 创建一个 [ExternalShuffleService](#creating-instance) 并[启动它](#start)。

`main` 会记录如下 DEBUG 日志：

```text
Adding shutdown hook
```

`main` 注册一个关闭钩子。触发时，关闭钩子会记录如下 INFO 日志，并调用 `ExternalShuffleService` 的 [stop](#stop)。

```text
Shutting down shuffle service.
```

## 创建实例 { #creating-instance }

创建 `ExternalShuffleService` 需要以下参数：

* <span id="sparkConf"> [SparkConf](../SparkConf.md)
* <span id="securityManager"> `SecurityManager`

以下情况会创建 `ExternalShuffleService`：

* [启动](#launch) `ExternalShuffleService` 独立应用程序时
* 创建 `Worker`（[Spark Standalone]({{ book.spark_standalone }}/Worker)）时（它会初始化一个 `ExternalShuffleService`）

## <span id="server"> TransportServer { #transportserver }

```scala
server: TransportServer
```

`ExternalShuffleService` 在[启动](#start)时创建一个 `TransportServer`，并在内部保存对它的引用。

`ExternalShuffleService` 使用 [ExternalBlockHandler](#blockHandler) 处理 RPC 消息（并提供 RDD 数据块和 shuffle 数据块）。

调用 `ExternalShuffleService` 的 [stop](#stop) 时，会调用 `TransportServer` 的 `close`。

`TransportServer` 用于指标统计。

## <span id="port"><span id="spark.shuffle.service.port"> 端口 { #port }

`ExternalShuffleService` 在[启动](#start)时，使用配置属性 [spark.shuffle.service.port](configuration-properties.md#spark.shuffle.service.port) 指定的端口作为监听端口。

## <span id="enabled"><span id="spark.shuffle.service.enabled"> spark.shuffle.service.enabled { #sparkshuffleserviceenabled }

配置属性 [spark.shuffle.service.enabled](configuration-properties.md#spark.shuffle.service.enabled) 决定是否启用 `ExternalShuffleService`（以及收到请求时是否应当[启动](#startIfEnabled)）。

## <span id="blockHandler"><span id="newShuffleBlockHandler"><span id="getBlockHandler"><span id="registeredExecutorsDB"> ExternalBlockHandler { #externalblockhandler }

```scala
blockHandler: ExternalBlockHandler
```

`ExternalShuffleService` 在[创建](#creating-instance)时会创建一个 [ExternalBlockHandler](ExternalBlockHandler.md)。

启用了配置属性 [spark.shuffle.service.db.enabled](configuration-properties.md#spark.shuffle.service.db.enabled) 和 [spark.shuffle.service.enabled](#enabled) 时，会传给 `ExternalBlockHandler` 一个[包含 registeredExecutors.ldb 文件的本地目录](#findRegisteredExecutorsDBFile)。

`blockHandler` 用于创建一个 [TransportContext](../network/TransportContext.md)，再由它创建 [TransportServer](#server)。

以下情况会使用 `blockHandler`：

* [applicationRemoved](#applicationRemoved)
* [executorRemoved](#executorRemoved)

### <span id="findRegisteredExecutorsDBFile"> findRegisteredExecutorsDBFile { #findregisteredexecutorsdbfile }

```scala
findRegisteredExecutorsDBFile(
  dbName: String): File
```

`findRegisteredExecutorsDBFile` 返回配置属性 [spark.local.dir](../configuration-properties.md#spark.local.dir) 所定义的本地目录中包含输入 `dbName` 文件的那个目录；没有定义任何目录时返回 `null`。

`findRegisteredExecutorsDBFile` 在配置属性 [spark.local.dir](../configuration-properties.md#spark.local.dir) 定义的各个本地目录中，查找名为 `dbName` 的文件。如果找不到，`findRegisteredExecutorsDBFile` 就取第一个本地目录。

如果配置属性 [spark.local.dir](../configuration-properties.md#spark.local.dir) 中没有定义本地目录，`findRegisteredExecutorsDBFile` 会记录如下 WARN 日志，并返回 `null`。

```text
'spark.local.dir' should be set first when we use db in ExternalShuffleService. Note that this only affects standalone mode.
```

## <span id="start"> 启动 ExternalShuffleService { #starting-externalshuffleservice }

```scala
start(): Unit
```

`start` 会记录如下 INFO 日志：

```text
Starting shuffle service on port [port] (auth enabled = [authEnabled])
```

启用认证时，`start` 会使用 [SecurityManager](#securityManager) 创建一个 `AuthServerBootstrap`。

`start` 创建一个 [TransportContext](../network/TransportContext.md)（传入 [ExternalBlockHandler](#blockHandler)），并请求它在指定的[端口](#port)上[创建服务器](../network/TransportContext.md#createServer)。

`start`……FIXME

以下情况会使用 `start`：

* 调用 `ExternalShuffleService` 的 [startIfEnabled](#startIfEnabled) 时，以及（作为命令行应用程序）[启动](#launch)时

## <span id="startIfEnabled"> startIfEnabled { #startifenabled }

```scala
startIfEnabled(): Unit
```

如果外部 shuffle 服务已[启用](#enabled)，`startIfEnabled` 就[启动](#start)它。

以下情况会使用 `startIfEnabled`：

* 调用 `Worker`（Spark Standalone）的 `startExternalShuffleService` 时

## <span id="executorRemoved"> Executor 移除通知 { #executor-removed-notification }

```scala
executorRemoved(
  executorId: String,
  appId: String): Unit
```

`executorRemoved` 调用 [ExternalBlockHandler](#blockHandler) 的 [executorRemoved](ExternalBlockHandler.md#executorRemoved)。

以下情况会使用 `executorRemoved`：

* 调用 `Worker`（[Spark Standalone]({{ book.spark_standalone }}/Worker)）的 `handleExecutorStateChanged` 时

## <span id="applicationRemoved"> 应用程序结束通知 { #application-finished-notification }

```scala
applicationRemoved(
  appId: String): Unit
```

`applicationRemoved` 调用 [ExternalBlockHandler](#blockHandler) 的 [applicationRemoved](ExternalBlockHandler.md#applicationRemoved)（启用 `cleanupLocalDirs` 标志）。

以下情况会使用 `applicationRemoved`：

* 请求 `Worker`（[Spark Standalone]({{ book.spark_standalone }}/Worker)）处理 `WorkDirCleanup` 消息以及调用其 `maybeCleanupApplication` 时

## 日志 { #logging }

为 `org.apache.spark.deploy.ExternalShuffleService` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.deploy.ExternalShuffleService=ALL
```

参见[日志](../spark-logging.md)。
