# AppStatusListener { #appstatuslistener }

`AppStatusListener` 是一种 [SparkListener](../SparkListener.md)，负责把应用程序的状态信息写入[数据存储](#kvstore)。

## 事件处理器 { #event-handlers }

事件处理器 | LiveEntity
--------------|-----------
 [onJobStart](../SparkListenerInterface.md#onJobStart) | <ul><li>`LiveJob`<li>`LiveStage`<li>`RDDOperationGraph`</ul>
 [onStageSubmitted](../SparkListenerInterface.md#onStageSubmitted) |

## 创建实例 { #creating-instance }

创建 `AppStatusListener` 需要以下参数：

* [ElementTrackingStore](#kvstore)
* <span id="conf"> [SparkConf](../SparkConf.md)
* [live](#live) 标志
* <span id="appStatusSource"> [AppStatusSource](AppStatusSource.md)（默认值：`None`）
* <span id="lastUpdateTime"> 最后更新时间（默认值：`None`）

以下情况会创建 `AppStatusListener`：

* 从 `AppStatusStore` 获取[正在运行的 Spark 应用程序的内存存储](AppStatusStore.md#createLiveStore)时（启用 [live](#live) 标志）
* 调用 `FsHistoryProvider` 的 [rebuildAppStore](../history-server/FsHistoryProvider.md#rebuildAppStore) 时（禁用 [live](#live) 标志）

## <span id="kvstore"> ElementTrackingStore { #elementtrackingstore }

[创建](#creating-instance) `AppStatusListener` 时会传入一个 [ElementTrackingStore](ElementTrackingStore.md)。

`AppStatusListener` [注册触发器](ElementTrackingStore.md#addTrigger)，用于清理存储中的状态：

* [cleanupExecutors](#cleanupExecutors)
* [cleanupJobs](#cleanupJobs)
* [cleanupStages](#cleanupStages)

调用 `ElementTrackingStore` 的 [write](ElementTrackingStore.md#write) 方法以及……FIXME

## <span id="live"> live 标志 { #live-flag }

[创建](#creating-instance) `AppStatusListener` 时会传入一个 `live` 标志。

`live` 标志表示 `AppStatusListener` 是为以下哪种情况创建的：

* 为活动的（_live_）Spark 应用程序创建时（用于 [AppStatusStore](AppStatusStore.md)）为 `true`
* 为 [Spark 历史服务器](../history-server/index.md) 创建时（用于 [FsHistoryProvider](../history-server/FsHistoryProvider.md)）为 `false`

## <span id="liveUpdate"> 为活动的 Spark 应用程序更新 ElementTrackingStore { #updating-elementtrackingstore-for-active-spark-application }

```scala
liveUpdate(
  entity: LiveEntity,
  now: Long): Unit
```

启用 [live](#live) 标志时，`liveUpdate` 会[更新 ElementTrackingStore](#update)。

## <span id="update"> 更新 ElementTrackingStore { #updating-elementtrackingstore }

```scala
update(
  entity: LiveEntity,
  now: Long,
  last: Boolean = false): Unit
```

`update` 以 [ElementTrackingStore](#kvstore) 为参数，并把 `checkTriggers` 标志设为给定的 `last` 标志，调用给定 [LiveEntity](LiveEntity.md) 的 [write](LiveEntity.md#write)。

## <span id="getOrCreateExecutor"> getOrCreateExecutor { #getorcreateexecutor }

```scala
getOrCreateExecutor(
  executorId: String,
  addTime: Long): LiveExecutor
```

`getOrCreateExecutor`……FIXME

以下情况会使用 `getOrCreateExecutor`：

* 调用 `AppStatusListener` 的 [onExecutorAdded](#onExecutorAdded) 和 [onBlockManagerAdded](#onBlockManagerAdded) 时

## <span id="getOrCreateStage"> getOrCreateStage { #getorcreatestage }

```scala
getOrCreateStage(
  info: StageInfo): LiveStage
```

`getOrCreateStage`……FIXME

以下情况会使用 `getOrCreateStage`：

* 调用 `AppStatusListener` 的 [onJobStart](#onJobStart) 和 [onStageSubmitted](#onStageSubmitted) 时
