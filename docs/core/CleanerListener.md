# CleanerListener

*CleanerListener* 是监听器的抽象。这些监听器可以[注册到 ContextCleaner](ContextCleaner.md#attachListener)，在 [RDD](#rddCleaned)、[广播变量](#broadcastCleaned)、[shuffle](#shuffleCleaned)、[累加器](#accumCleaned)和[已创建检查点的 RDD](#checkpointCleaned) 被清理时收到通知。

## rddCleaned 回调方法 { #rddCleaned }

```scala
rddCleaned(
  rddId: Int): Unit
```

以下情况会使用 rddCleaned：……FIXME

## broadcastCleaned 回调方法 { #broadcastCleaned }

```scala
broadcastCleaned(
  broadcastId: Long): Unit
```

以下情况会使用 broadcastCleaned：……FIXME

## shuffleCleaned 回调方法 { #shuffleCleaned }

```scala
shuffleCleaned(
  shuffleId: Int,
  blocking: Boolean): Unit
```

以下情况会使用 shuffleCleaned：……FIXME

## accumCleaned 回调方法 { #accumCleaned }

```scala
accumCleaned(
  accId: Long): Unit
```

以下情况会使用 accumCleaned：……FIXME

## checkpointCleaned 回调方法 { #checkpointCleaned }

```scala
checkpointCleaned(
  rddId: Long): Unit
```

以下情况会使用 checkpointCleaned：……FIXME
