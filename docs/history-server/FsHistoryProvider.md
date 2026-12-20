# FsHistoryProvider { #fshistoryprovider }

`FsHistoryProvider` 是 [Spark 历史服务器](index.md)默认的 [ApplicationHistoryProvider](ApplicationHistoryProvider.md)。

## 创建实例 { #creating-instance }

创建 `FsHistoryProvider` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="clock"> `Clock`（默认值：`SystemClock`）

[启动](HistoryServer.md#main)独立应用程序 `HistoryServer` 且未定义配置属性 [spark.history.provider](configuration-properties.md#spark.history.provider) 时，会创建 `FsHistoryProvider`。

## <span id="storePath"> 应用程序历史缓存的路径 { #path-of-application-history-cache }

```scala
storePath: Option[File]
```

`FsHistoryProvider` 用配置属性 [spark.history.store.path](configuration-properties.md#spark.history.store.path) 指定缓存应用程序历史的目录。

定义了 `storePath` 时，`FsHistoryProvider` 使用 [LevelDB](../core/LevelDB.md) 作为 [KVStore](#listing)；否则使用 [InMemoryStore](../core/InMemoryStore.md)。

定义了 `storePath` 时，`FsHistoryProvider` 使用 [HistoryServerDiskManager](HistoryServerDiskManager.md) 作为[磁盘管理器](#diskManager)。

## <span id="diskManager"> 磁盘管理器 { #disk-manager }

```scala
diskManager: Option[HistoryServerDiskManager]
```

[创建](#creating-instance)时，如果根据配置属性 [spark.history.store.path](configuration-properties.md#spark.history.store.path) 定义了 [storePath](#storePath)，`FsHistoryProvider` 会创建一个 [HistoryServerDiskManager](HistoryServerDiskManager.md)。

`FsHistoryProvider` 在以下操作中使用 `HistoryServerDiskManager`：

* [startPolling](#startPolling)
* [getAppUI](#getAppUI)
* [onUIDetached](#onUIDetached)
* [cleanAppData](#cleanAppData)

## <span id="getAppUI"> Spark 应用程序的 SparkUI { #sparkui-of-spark-application }

```scala
getAppUI(
  appId: String,
  attemptId: Option[String]): Option[LoadedAppUI]
```

`getAppUI` 是 [ApplicationHistoryProvider](ApplicationHistoryProvider.md#getAppUI) 抽象的一部分。

`getAppUI`……FIXME

## <span id="onUIDetached"> onUIDetached { #onuidetached }

```scala
onUIDetached(): Unit
```

`onUIDetached` 是 [ApplicationHistoryProvider](ApplicationHistoryProvider.md#onUIDetached) 抽象的一部分。

`onUIDetached`……FIXME

## <span id="loadDiskStore"> loadDiskStore { #loaddiskstore }

```scala
loadDiskStore(
  dm: HistoryServerDiskManager,
  appId: String,
  attempt: AttemptInfoWrapper): KVStore
```

`loadDiskStore`……FIXME

[getAppUI](#getAppUI) 中会使用 `loadDiskStore`（在 [HistoryServerDiskManager](#diskManager) 可用时）。

## <span id="createInMemoryStore"> createInMemoryStore { #createinmemorystore }

```scala
createInMemoryStore(
  attempt: AttemptInfoWrapper): KVStore
```

`createInMemoryStore`……FIXME

[getAppUI](#getAppUI) 中会使用 `createInMemoryStore`。

## <span id="rebuildAppStore"> rebuildAppStore { #rebuildappstore }

```scala
rebuildAppStore(
  store: KVStore,
  reader: EventLogFileReader,
  lastUpdated: Long): Unit
```

`rebuildAppStore`……FIXME

[loadDiskStore](#loadDiskStore) 和 [createInMemoryStore](#createInMemoryStore) 中会使用 `rebuildAppStore`。

## <span id="cleanAppData"> cleanAppData { #cleanappdata }

```scala
cleanAppData(
  appId: String,
  attemptId: Option[String],
  logPath: String): Unit
```

`cleanAppData`……FIXME

[checkForLogs](#checkForLogs) 和 [deleteAttemptLogs](#deleteAttemptLogs) 中会使用 `cleanAppData`。

## <span id="startPolling"> 轮询日志 { #polling-for-logs }

```scala
startPolling(): Unit
```

`startPolling`……FIXME

[initialize](#initialize) 和 [startSafeModeCheckThread](#startSafeModeCheckThread) 中会使用 `startPolling`。

### <span id="checkForLogs"> 检查可用的事件日志 { #checking-available-event-logs }

```scala
checkForLogs(): Unit
```

`checkForLogs`……FIXME

## 日志 { #logging }

为 `org.apache.spark.deploy.history.FsHistoryProvider` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.deploy.history.FsHistoryProvider=ALL
```

参见[日志](../spark-logging.md)。
