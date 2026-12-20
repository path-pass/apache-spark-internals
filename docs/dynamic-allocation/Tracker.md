# Tracker { #tracker }

`Tracker` 是 [ExecutorMonitor](ExecutorMonitor.md) 的私有内部类。

## 创建实例 { #creating-instance }

创建 `Tracker` 需要以下参数：

* <span id="resourceProfileId"> resourceProfileId

以下情况会创建 `Tracker`：

* 调用 `ExecutorMonitor` 的 [ensureExecutorIsTracked](ExecutorMonitor.md#ensureExecutorIsTracked) 时

## <span id="cachedBlocks"> cachedBlocks 内部注册表 { #cachedblocks-internal-registry }

```scala
cachedBlocks: Map[Int, BitSet]
```

`Tracker` 用 `cachedBlocks` 内部注册表记录缓存的数据块（存储在 executor 中的 RDD ID 和分区 ID）。

以下情况会使用 `cachedBlocks`：

* 调用 `ExecutorMonitor` 的 [onBlockUpdated](ExecutorMonitor.md#onBlockUpdated)、[onUnpersistRDD](ExecutorMonitor.md#onUnpersistRDD) 时
* 调用 `Tracker` 的 [updateTimeout](#updateTimeout) 时

## <span id="removeShuffle"> removeShuffle { #removeshuffle }

```scala
removeShuffle(
  id: Int): Unit
```

`removeShuffle`……FIXME

以下情况会使用 `removeShuffle`：

* 调用 `ExecutorMonitor` 的 [cleanupShuffle](ExecutorMonitor.md#cleanupShuffle) 时

## <span id="updateActiveShuffles"> updateActiveShuffles { #updateactiveshuffles }

```scala
updateActiveShuffles(
  ids: Iterable[Int]): Unit
```

`updateActiveShuffles`……FIXME

以下情况会使用 `updateActiveShuffles`：

* 调用 `ExecutorMonitor` 的 [onJobStart](ExecutorMonitor.md#onJobStart) 和 [onJobEnd](ExecutorMonitor.md#onJobEnd) 时

## <span id="updateRunningTasks"> updateRunningTasks { #updaterunningtasks }

```scala
updateRunningTasks(
  delta: Int): Unit
```

`updateRunningTasks`……FIXME

以下情况会使用 `updateRunningTasks`：

* 调用 `ExecutorMonitor` 的 [onTaskStart](ExecutorMonitor.md#onTaskStart)、[onTaskEnd](ExecutorMonitor.md#onTaskEnd) 和 [onExecutorAdded](ExecutorMonitor.md#onExecutorAdded) 时

## <span id="updateTimeout"> updateTimeout { #updatetimeout }

```scala
updateTimeout(): Unit
```

`updateTimeout`……FIXME

以下情况会使用 `updateTimeout`：

* 调用 `ExecutorMonitor` 的 [onBlockUpdated](ExecutorMonitor.md#onBlockUpdated) 和 [onUnpersistRDD](ExecutorMonitor.md#onUnpersistRDD) 时
* 调用 `Tracker` 的 [updateRunningTasks](#updateRunningTasks)、[removeShuffle](#removeShuffle)、[updateActiveShuffles](#updateActiveShuffles) 时
