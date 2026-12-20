# ExecutorMonitor { #executormonitor }

`ExecutorMonitor` 既是 [SparkListener](../SparkListener.md)，也是 [CleanerListener](../core/CleanerListener.md)。

## 创建实例 { #creating-instance }

创建 `ExecutorMonitor` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="client"> [ExecutorAllocationClient](ExecutorAllocationClient.md)
* <span id="listenerBus"> [LiveListenerBus](../scheduler/LiveListenerBus.md)
* <span id="clock"> `Clock`

以下情况会创建 `ExecutorMonitor`：

* [创建](ExecutorAllocationManager.md#executorMonitor) `ExecutorAllocationManager` 时

## <span id="shuffleIds"> shuffleIds 注册表 { #shuffleids-registry }

```scala
shuffleIds: Set[Int]
```

`ExecutorMonitor` 用一个可变的 `HashSet` 记录 shuffle ID……FIXME

只有启用了 [shuffleTrackingEnabled](#shuffleTrackingEnabled)，才会初始化 `shuffleIds`。

`Tracker` 内部类在以下方法中使用 `shuffleIds`：

* `updateTimeout`、`addShuffle`、`removeShuffle` 和 `updateActiveShuffles`

## <span id="executors"> Executor 注册表 { #executors-registry }

```scala
executors: ConcurrentHashMap[String, Tracker]
```

`ExecutorMonitor` 用一个 Java [ConcurrentHashMap]({{ java.api }}/java/util/concurrent/ConcurrentHashMap.html) 记录可用的 executor。

以下情况会添加 executor（通过 [ensureExecutorIsTracked](#ensureExecutorIsTracked)）：

* [onBlockUpdated](#onBlockUpdated)
* [onExecutorAdded](#onExecutorAdded)
* [onTaskStart](#onTaskStart)

[onExecutorRemoved](#onExecutorRemoved) 时会移除 executor。

[reset](#reset) 时会移除所有 executor。

以下情况会使用 `executors`：

* [onOtherEvent](#onOtherEvent)（[cleanupShuffle](#cleanupShuffle)）
* [executorCount](#executorCount)
* [executorsKilled](#executorsKilled)
* [onUnpersistRDD](#onUnpersistRDD)
* [onTaskEnd](#onTaskEnd)
* [onJobStart](#onJobStart)
* [onJobEnd](#onJobEnd)
* [pendingRemovalCount](#pendingRemovalCount)
* [timedOutExecutors](#timedOutExecutors)

## <span id="fetchFromShuffleSvcEnabled"> fetchFromShuffleSvcEnabled 标志 { #fetchfromshufflesvcenabled-flag }

```scala
fetchFromShuffleSvcEnabled: Boolean
```

`ExecutorMonitor` 根据配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 和 [spark.shuffle.service.fetch.rdd.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.fetch.rdd.enabled) 的值初始化内部标志 `fetchFromShuffleSvcEnabled`。

上述两个配置属性都启用时，`fetchFromShuffleSvcEnabled` 处于启用状态（`true`）。

以下情况会使用 `fetchFromShuffleSvcEnabled`：

* [onBlockUpdated](#onBlockUpdated)

## <span id="shuffleTrackingEnabled"> shuffleTrackingEnabled 标志 { #shuffletrackingenabled-flag }

```scala
shuffleTrackingEnabled: Boolean
```

`ExecutorMonitor` 根据配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 和 [spark.dynamicAllocation.shuffleTracking.enabled](configuration-properties.md#spark.dynamicAllocation.shuffleTracking.enabled) 的值初始化内部标志 `shuffleTrackingEnabled`。

满足以下条件时，`shuffleTrackingEnabled` 处于启用状态（`true`）：

1. 关闭了 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled)
1. 启用了 [spark.dynamicAllocation.shuffleTracking.enabled](configuration-properties.md#spark.dynamicAllocation.shuffleTracking.enabled)

启用时，`shuffleTrackingEnabled` 用于跳过以下方法的执行（使其成为空操作）：

* [onJobStart](#onJobStart)
* [onJobEnd](#onJobEnd)

关闭时，以下各项会使用 `shuffleTrackingEnabled`：

* [onTaskEnd](#onTaskEnd)
* [shuffleCleaned](#shuffleCleaned)
* [shuffleIds](#shuffleIds)

## <span id="storageTimeoutNs"> spark.dynamicAllocation.cachedExecutorIdleTimeout { #sparkdynamicallocationcachedexecutoridletimeout }

`ExecutorMonitor` 读取配置属性 [spark.dynamicAllocation.cachedExecutorIdleTimeout](configuration-properties.md#spark.dynamicAllocation.cachedExecutorIdleTimeout)，供 `Tracker` 在 [updateTimeout](Tracker.md#updateTimeout) 中使用。

## <span id="onBlockUpdated"> onBlockUpdated { #onblockupdated }

```scala
onBlockUpdated(
  event: SparkListenerBlockUpdated): Unit
```

`onBlockUpdated` 是 [SparkListenerInterface](../SparkListenerInterface.md#onBlockUpdated) 抽象的一部分。

`onBlockUpdated`……FIXME

## <span id="onExecutorAdded"> onExecutorAdded { #onexecutoradded }

```scala
onExecutorAdded(
  event: SparkListenerExecutorAdded): Unit
```

`onExecutorAdded` 是 [SparkListenerInterface](../SparkListenerInterface.md#onExecutorAdded) 抽象的一部分。

`onExecutorAdded`……FIXME

## <span id="onExecutorRemoved"> onExecutorRemoved { #onexecutorremoved }

```scala
onExecutorRemoved(
  event: SparkListenerExecutorRemoved): Unit
```

`onExecutorRemoved` 是 [SparkListenerInterface](../SparkListenerInterface.md#onExecutorRemoved) 抽象的一部分。

`onExecutorRemoved`……FIXME

## <span id="onJobEnd"> onJobEnd { #onjobend }

```scala
onJobEnd(
  event: SparkListenerJobEnd): Unit
```

`onJobEnd` 是 [SparkListenerInterface](../SparkListenerInterface.md#onJobEnd) 抽象的一部分。

`onJobEnd`……FIXME

## <span id="onJobStart"> onJobStart { #onjobstart }

```scala
onJobStart(
  event: SparkListenerJobStart): Unit
```

`onJobStart` 是 [SparkListenerInterface](../SparkListenerInterface.md#onJobStart) 抽象的一部分。

!!! note
    [shuffleTrackingEnabled](#shuffleTrackingEnabled) 标志关闭（`false`）时，`onJobStart` 什么也不做，直接返回。

`onJobStart` 从输入的 `SparkListenerJobStart` 获取 [StageInfo](../SparkListenerEvent.md#SparkListenerJobStart-stageInfos)，并转换……FIXME

## <span id="onOtherEvent"> onOtherEvent { #onotherevent }

```scala
onOtherEvent(
  event: SparkListenerEvent): Unit
```

`onOtherEvent` 是 [SparkListenerInterface](../SparkListenerInterface.md#onOtherEvent) 抽象的一部分。

`onOtherEvent`……FIXME

### <span id="cleanupShuffle"> cleanupShuffle { #cleanupshuffle }

```scala
cleanupShuffle(
  id: Int): Unit
```

`cleanupShuffle`……FIXME

[onOtherEvent](#onOtherEvent) 时会使用 `cleanupShuffle`

## <span id="onTaskEnd"> onTaskEnd { #ontaskend }

```scala
onTaskEnd(
  event: SparkListenerTaskEnd): Unit
```

`onTaskEnd` 是 [SparkListenerInterface](../SparkListenerInterface.md#onTaskEnd) 抽象的一部分。

`onTaskEnd`……FIXME

## <span id="onTaskStart"> onTaskStart { #ontaskstart }

```scala
onTaskStart(
  event: SparkListenerTaskStart): Unit
```

`onTaskStart` 是 [SparkListenerInterface](../SparkListenerInterface.md#onTaskStart) 抽象的一部分。

`onTaskStart`……FIXME

## <span id="onUnpersistRDD"> onUnpersistRDD { #onunpersistrdd }

```scala
onUnpersistRDD(
  event: SparkListenerUnpersistRDD): Unit
```

`onUnpersistRDD` 是 [SparkListenerInterface](../SparkListenerInterface.md#onUnpersistRDD) 抽象的一部分。

`onUnpersistRDD`……FIXME

## <span id="reset"> reset { #reset }

```scala
reset(): Unit
```

`reset`……FIXME

以下情况会使用 `reset`：

* FIXME

## <span id="shuffleCleaned"> shuffleCleaned { #shufflecleaned }

```scala
shuffleCleaned(
  shuffleId: Int): Unit
```

`shuffleCleaned` 是 [CleanerListener](../core/CleanerListener.md#shuffleCleaned) 抽象的一部分。

`shuffleCleaned`……FIXME

## <span id="timedOutExecutors"> timedOutExecutors { #timedoutexecutors }

```scala
timedOutExecutors(): Seq[String]
timedOutExecutors(
  when: Long): Seq[String]
```

`timedOutExecutors`……FIXME

以下情况会使用 `timedOutExecutors`：

* 调用 `ExecutorAllocationManager` 的 [schedule](ExecutorAllocationManager.md#schedule) 时

## <span id="executorCount"> executorCount { #executorcount }

```scala
executorCount: Int
```

`executorCount`……FIXME

以下情况会使用 `executorCount`：

* 调用 `ExecutorAllocationManager` 的 [addExecutors](ExecutorAllocationManager.md#addExecutors) 和 [removeExecutors](ExecutorAllocationManager.md#removeExecutors) 时
* 从 `ExecutorAllocationManagerSource` 获取性能指标 [numberAllExecutors](ExecutorAllocationManagerSource.md#numberAllExecutors) 时

## <span id="pendingRemovalCount"> pendingRemovalCount { #pendingremovalcount }

```scala
pendingRemovalCount: Int
```

`pendingRemovalCount`……FIXME

以下情况会使用 `pendingRemovalCount`：

* 调用 `ExecutorAllocationManager` 的 [removeExecutors](ExecutorAllocationManager.md#removeExecutors) 时
* 从 `ExecutorAllocationManagerSource` 获取性能指标 [numberExecutorsPendingToRemove](ExecutorAllocationManagerSource.md#numberExecutorsPendingToRemove) 时

## <span id="executorsKilled"> executorsKilled { #executorskilled }

```scala
executorsKilled(
  ids: Seq[String]): Unit
```

`executorsKilled`……FIXME

以下情况会使用 `executorsKilled`：

* 调用 `ExecutorAllocationManager` 的 [removeExecutors](ExecutorAllocationManager.md#removeExecutors) 时

## <span id="ensureExecutorIsTracked"> ensureExecutorIsTracked { #ensureexecutoristracked }

```scala
ensureExecutorIsTracked(
  id: String,
  resourceProfileId: Int): Tracker
```

`ensureExecutorIsTracked`……FIXME

以下情况会使用 `ensureExecutorIsTracked`：

* [onBlockUpdated](#onBlockUpdated)
* [onExecutorAdded](#onExecutorAdded)
* [onTaskStart](#onTaskStart)

## <span id="getResourceProfileId"> getResourceProfileId { #getresourceprofileid }

```scala
getResourceProfileId(
  executorId: String): Int
```

`getResourceProfileId`……FIXME

`getResourceProfileId` 仅用于测试。
