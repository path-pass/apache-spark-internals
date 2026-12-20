# HistoryServerDiskManager { #historyserverdiskmanager }

`HistoryServerDiskManager` 是 [FsHistoryProvider](FsHistoryProvider.md#diskManager) 的磁盘管理器。

## 创建实例 { #creating-instance }

创建 `HistoryServerDiskManager` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="path"> 路径
* <span id="listing"> [KVStore](../core/KVStore.md)
* <span id="clock"> `Clock`

以下情况会创建 `HistoryServerDiskManager`：

* 创建 `FsHistoryProvider`（并初始化 [diskManager](FsHistoryProvider.md#diskManager)）时

## <span id="initialize"> 初始化 { #initializing }

```scala
initialize(): Unit
```

`initialize`……FIXME

以下情况会使用 `initialize`：

* 调用 `FsHistoryProvider` 的 [startPolling](FsHistoryProvider.md#startPolling) 时

## <span id="release"> 释放应用程序存储 { #releasing-application-store }

```scala
release(
  appId: String,
  attemptId: Option[String],
  delete: Boolean = false): Unit
```

`release`……FIXME

以下情况会使用 `release`：

* 调用 `FsHistoryProvider` 的 [onUIDetached](FsHistoryProvider.md#onUIDetached)、[cleanAppData](FsHistoryProvider.md#cleanAppData) 和 [loadDiskStore](FsHistoryProvider.md#loadDiskStore) 时
