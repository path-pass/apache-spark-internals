# BroadcastManager { #broadcastmanager }

`BroadcastManager` 管理一个 [TorrentBroadcastFactory](#broadcastFactory)。

![BroadcastManager、SparkEnv 和 BroadcastFactory](../images/core/BroadcastManager.png)

!!! note
    从 [Spark 2.0](https://issues.apache.org/jira/browse/SPARK-12588) 起，不能再接入自定义的 [BroadcastFactory](BroadcastFactory.md)，[TorrentBroadcastFactory](TorrentBroadcastFactory.md) 是唯一已知的实现。

## 创建实例 { #creating-instance }

创建 `BroadcastManager` 需要以下参数：

* <span id="isDriver"> `isDriver` 标志
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="securityManager"> `SecurityManager`

创建过程中，会调用 `BroadcastManager` 的 [initialize](#initialize)。

以下情况会创建 `BroadcastManager`：

* 使用 `SparkEnv` 工具（为 driver 和 executor）[创建基础 SparkEnv](../SparkEnv.md#create) 时

### <span id="initialize"> 初始化 { #initializing }

```scala
initialize(): Unit
```

如果尚未初始化，`initialize` 会创建一个 [TorrentBroadcastFactory](#broadcastFactory)，并请求它[初始化自身](TorrentBroadcastFactory.md#initialize)。

## <span id="broadcastFactory"> TorrentBroadcastFactory { #torrentbroadcastfactory }

`BroadcastManager` 管理一个 [BroadcastFactory](BroadcastFactory.md)：

* [创建](#creating-instance) `BroadcastManager` 并调用其 [initialize](#initialize) 方法时，创建并初始化 `BroadcastFactory`

* `BroadcastManager` 停止时，也停止 `BroadcastFactory`

在被请求执行以下操作时，`BroadcastManager` 会使用该 `BroadcastFactory`：

* [创建新的广播变量](#newBroadcast)
* [删除广播变量](#unbroadcast)

## <span id="newBroadcast"> 创建广播变量 { #creating-broadcast-variable }

```scala
newBroadcast(
  value_ : T,
  isLocal: Boolean): Broadcast[T]
```

`newBroadcast` 使用[下一个可用的广播 ID](#nextBroadcastId)，向 [BroadcastFactory](#broadcastFactory) 请求一个[新的广播变量](BroadcastFactory.md#newBroadcast)。

以下情况会使用 `newBroadcast`：

* 向 `SparkContext` 请求[新的广播变量](../SparkContext.md#broadcast)时
* 使用 `MapOutputTracker` 工具执行 [serializeMapStatuses](../scheduler/MapOutputTracker.md#serializeMapStatuses) 时

## <span id="nextBroadcastId"> 广播变量的唯一标识符 { #unique-identifiers-of-broadcast-variables }

`BroadcastManager` 跟踪[广播变量](#newBroadcast)，并为它们分配唯一且连续的标识符。

## <span id="MapOutputTrackerMaster"> MapOutputTrackerMaster { #mapoutputtrackermaster }

`BroadcastManager` 用于创建 [MapOutputTrackerMaster](../scheduler/MapOutputTrackerMaster.md#BroadcastManager)

## <span id="unbroadcast"> 删除广播变量 { #deleting-broadcast-variable }

```scala
unbroadcast(
  id: Long,
  removeFromDriver: Boolean,
  blocking: Boolean): Unit
```

`unbroadcast` 请求 [BroadcastFactory](#broadcastFactory) 按 `id` [删除广播变量](BroadcastFactory.md#unbroadcast)。

以下情况会使用 `unbroadcast`：

* 请求 `ContextCleaner` [清理广播变量](../core/ContextCleaner.md#doCleanupBroadcast)时
