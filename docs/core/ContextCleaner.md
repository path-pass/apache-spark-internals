# ContextCleaner { #contextcleaner }

`ContextCleaner` 是一个 Spark 服务，负责对 [shuffle](#registerShuffleForCleanup)、[RDD](#registerRDDForCleanup)、[广播变量](#registerBroadcastForCleanup)、[累加器](#registerAccumulatorForCleanup)和[已创建检查点的 RDD](#registerRDDCheckpointDataForCleanup) 进行[应用程序范围内的垃圾回收](#keepCleaning)（*清理*），目的是降低长时间运行、数据量大的 Spark 应用程序的内存需求。

![ContextCleaner 与 SparkContext](../images/core/ContextCleaner.png)

## 创建实例 { #creating-instance }

创建 ContextCleaner 需要以下参数：

* <span id="sc"></span> [SparkContext](../SparkContext.md)

启用配置属性 [spark.cleaner.referenceTracking](../configuration-properties.md#spark.cleaner.referenceTracking) 后，创建 [SparkContext](../SparkContext.md) 时会创建 `ContextCleaner` 并调用其 [start](#start)。

## Spark Context Cleaner 清理线程 { #cleaningThread }

ContextCleaner 使用守护线程 *Spark Context Cleaner* 清理 RDD、shuffle 和广播变量的状态。

调用 ContextCleaner 的 [start](#start) 时会启动 Spark Context Cleaner 线程。

## <span id="attachListener"></span>CleanerListeners { #listeners }

ContextCleaner 允许通过 `attachListener` 方法注册 [CleanerListener](CleanerListener.md)，以便在对象被清理时收到通知。

```scala
attachListener(
  listener: CleanerListener): Unit
```

## doCleanupRDD 方法 { #doCleanupRDD }

```scala
doCleanupRDD(
  rddId: Int,
  blocking: Boolean): Unit
```

doCleanupRDD……FIXME

ContextCleaner 的 [keepCleaning](#keepCleaning) 处理 CleanRDD 时会调用 doCleanupRDD。

## keepCleaning 内部方法 { #keepCleaning }

```scala
keepCleaning(): Unit
```

keepCleaning 会一直运行，直到调用 ContextCleaner 的 [stop](#stop)。keepCleaning……FIXME

keepCleaning 会记录如下 DEBUG 日志：

```text
Got cleaning task [task]
```

keepCleaning 运行在 [Spark Context Cleaner 清理线程](#cleaningThread)中。调用 ContextCleaner 的 [start](#start) 时会启动该线程，且只启动一次。

## registerRDDCheckpointDataForCleanup 方法 { #registerRDDCheckpointDataForCleanup }

```scala
registerRDDCheckpointDataForCleanup[T](
  rdd: RDD[_],
  parentId: Int): Unit
```

registerRDDCheckpointDataForCleanup……FIXME

在启用配置属性 [spark.cleaner.referenceTracking.cleanCheckpoints](../configuration-properties.md) 的情况下调用 ContextCleaner 的 doCheckpoint 时，会使用 registerRDDCheckpointDataForCleanup。

## registerBroadcastForCleanup 方法 { #registerBroadcastForCleanup }

```scala
registerBroadcastForCleanup[T](
  broadcast: Broadcast[T]): Unit
```

registerBroadcastForCleanup……FIXME

使用 SparkContext [创建广播变量](../SparkContext.md)时会使用 registerBroadcastForCleanup。

## registerRDDForCleanup 方法 { #registerRDDForCleanup }

```scala
registerRDDForCleanup(
  rdd: RDD[_]): Unit
```

registerRDDForCleanup……FIXME

[RDD.persist](../rdd/RDD.md) 操作会使用 registerRDDForCleanup。

## registerAccumulatorForCleanup 方法 { #registerAccumulatorForCleanup }

```scala
registerAccumulatorForCleanup(
  a: AccumulatorV2[_, _]): Unit
```

registerAccumulatorForCleanup……FIXME

调用 AccumulatorV2 的 register 时会使用 registerAccumulatorForCleanup。

## 停止 ContextCleaner { #stop }

```scala
stop(): Unit
```

stop……FIXME

调用 SparkContext 的 [stop](../SparkContext.md) 时会使用 stop。

## 启动 ContextCleaner { #start }

```scala
start(): Unit
```

start 启动[清理线程](#cleaningThread)，并按配置属性 [spark.cleaner.periodicGC.interval](../configuration-properties.md) 指定的间隔，定期调用 `System.gc()` 请求 JVM 执行垃圾回收。

[periodicGCService 执行器服务](#periodicGCService)负责调度这项请求 JVM 执行垃圾回收的操作。

创建 [SparkContext](../SparkContext.md) 时会使用 `start`。

## periodicGCService 单线程执行器服务 { #periodicGCService }

periodicGCService 是一个名为 *context-cleaner-periodic-gc* 的内部单线程 [执行器服务]({{ java.api }}/java/util/concurrent/ScheduledExecutorService.html)，用于请求 JVM 执行垃圾回收。

这项定期任务随 [ContextCleaner 的启动](#start)而开始，随[其停止](#stop)而结束。

## 注册待清理的 ShuffleDependency { #registerShuffleForCleanup }

```scala
registerShuffleForCleanup(
  shuffleDependency: ShuffleDependency[_, _, _]): Unit
```

registerShuffleForCleanup 把给定的 [ShuffleDependency](../rdd/ShuffleDependency.md) 注册为待清理对象。

在内部，registerShuffleForCleanup 只是针对给定的 ShuffleDependency 执行 [registerForCleanup](#registerForCleanup)。

创建 [ShuffleDependency](../rdd/ShuffleDependency.md) 时会使用 `registerShuffleForCleanup`。

## 注册待清理的对象引用 { #registerForCleanup }

```scala
registerForCleanup(
  objectForCleanup: AnyRef,
  task: CleanupTask): Unit
```

registerForCleanup 把输入的 objectForCleanup 加入内部队列 [referenceBuffer](#referenceBuffer)。

尽管输入 `objectForCleanup` 的类型是最宽泛的 `AnyRef`，它的实际类型是 `CleanupTaskWeakReference`，这是对 Java [java.lang.ref.WeakReference]({{ java.api }}/java/lang/ref/WeakReference.html) 的自定义扩展。

调用 ContextCleaner 的 [registerRDDForCleanup](#registerRDDForCleanup)、[registerAccumulatorForCleanup](#registerAccumulatorForCleanup)、[registerShuffleForCleanup](#registerShuffleForCleanup)、[registerBroadcastForCleanup](#registerBroadcastForCleanup) 和 [registerRDDCheckpointDataForCleanup](#registerRDDCheckpointDataForCleanup) 时，会使用 registerForCleanup。

## 清理 Shuffle { #doCleanupShuffle }

```scala
doCleanupShuffle(
  shuffleId: Int,
  blocking: Boolean): Unit
```

doCleanupShuffle 执行 shuffle 清理，即从当前的 [MapOutputTrackerMaster](../scheduler/MapOutputTrackerMaster.md) 和 [BlockManagerMaster](../storage/BlockManagerMaster.md) 中移除该 shuffle。doCleanupShuffle 还会通知 [CleanerListener](CleanerListener.md)。

执行 doCleanupShuffle 时，其内部会记录如下 DEBUG 日志：

```text
Cleaning shuffle [id]
```

doCleanupShuffle 通过 [SparkEnv](../SparkEnv.md) 访问 [MapOutputTracker](../SparkEnv.md#mapOutputTracker)，以[注销给定的 shuffle](../scheduler/MapOutputTracker.md#unregisterShuffle)。

doCleanupShuffle 通过 [SparkEnv](../SparkEnv.md) 访问 [BlockManagerMaster](../SparkEnv.md#blockManager)，以[移除给定 shuffleId 的 shuffle 数据块](../storage/BlockManagerMaster.md)。

doCleanupShuffle 通知所有已注册的 [CleanerListener](#listeners)，告知它们 [shuffle 已清理完毕](CleanerListener.md#shuffleCleaned)。

最后，doCleanupShuffle 会记录如下 DEBUG 日志：

```text
Cleaned shuffle [id]
```

发生任何异常时，doCleanupShuffle 会记录如下 ERROR 日志以及异常本身：

```text
Error cleaning shuffle [id]
```

请求 ContextCleaner [清理 shuffle 引用](#keepCleaning)时会使用 doCleanupShuffle。有意思的是，Spark MLlib 拟合 `ALSModel` 时也会使用它。

## 日志 { #logging }

为 `org.apache.spark.ContextCleaner` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.ContextCleaner=ALL
```

参见[日志](../spark-logging.md)。

## 内部属性 { #internal-properties }

### referenceBuffer { #referenceBuffer }

### referenceQueue { #referenceQueue }
