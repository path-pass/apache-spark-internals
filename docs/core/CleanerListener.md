# CleanerListener

!!! note "中文版补充"

    本页中英文原版标为 FIXME 的内容，由中文版根据 Spark 4.2.0 源码补写；`shuffleCleaned` 的签名也已按该版本更新。

*CleanerListener* 是监听器的抽象。这些监听器可以[注册到 ContextCleaner](ContextCleaner.md#attachListener)，在 [RDD](#rddCleaned)、[广播变量](#broadcastCleaned)、[shuffle](#shuffleCleaned)、[累加器](#accumCleaned)和[已创建检查点的 RDD](#checkpointCleaned) 被清理时收到通知。

!!! note

    清理默认可能是非阻塞的（例如 shuffle），因此收到通知时，executor 上的数据块不一定已经全部删除。

## rddCleaned 回调方法 { #rddCleaned }

```scala
rddCleaned(
  rddId: Int): Unit
```

[ContextCleaner](ContextCleaner.md#doCleanupRDD) 清理 RDD 之后使用 `rddCleaned`。

## broadcastCleaned 回调方法 { #broadcastCleaned }

```scala
broadcastCleaned(
  broadcastId: Long): Unit
```

`ContextCleaner` 清理广播变量之后使用 `broadcastCleaned`（`doCleanupBroadcast`）。

## shuffleCleaned 回调方法 { #shuffleCleaned }

```scala
shuffleCleaned(
  shuffleId: Int): Unit
```

[ContextCleaner](ContextCleaner.md#doCleanupShuffle) 清理 shuffle 之后使用 `shuffleCleaned`。

[ExecutorMonitor](../dynamic-allocation/ExecutorMonitor.md) 是一种 `CleanerListener`，只处理这一个回调：启用 shuffle 跟踪时，发布 `ShuffleCleanedEvent` 事件。

## accumCleaned 回调方法 { #accumCleaned }

```scala
accumCleaned(
  accId: Long): Unit
```

`ContextCleaner` 清理累加器之后使用 `accumCleaned`（`doCleanupAccum`）。

## checkpointCleaned 回调方法 { #checkpointCleaned }

```scala
checkpointCleaned(
  rddId: Long): Unit
```

`ContextCleaner` 清理 RDD 的可靠检查点数据之后使用 `checkpointCleaned`（`doCleanCheckpoint`）。
