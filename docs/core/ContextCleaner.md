# ContextCleaner { #contextcleaner }

`ContextCleaner` 是一个 Spark 服务，负责对 <<registerShuffleForCleanup, shuffle>>、<<registerRDDForCleanup, RDD>>、<<registerBroadcastForCleanup, 广播变量>>、<<registerAccumulatorForCleanup, 累加器>>和<<registerRDDCheckpointDataForCleanup, 已创建检查点的 RDD>> 进行<<keepCleaning, 应用程序范围内的垃圾回收>>（*清理*），目的是降低长时间运行、数据量大的 Spark 应用程序的内存需求。

![ContextCleaner 与 SparkContext](../images/core/ContextCleaner.png)

## 创建实例 { #creating-instance }

创建 ContextCleaner 需要以下参数：

* [[sc]] SparkContext.md[]

启用配置属性 configuration-properties.md#spark.cleaner.referenceTracking[spark.cleaner.referenceTracking] 后，创建 [SparkContext](../SparkContext.md) 时会创建 `ContextCleaner` 并调用其 [start](#start)。

== [[cleaningThread]] Spark Context Cleaner 清理线程

ContextCleaner 使用守护线程 *Spark Context Cleaner* 清理 RDD、shuffle 和广播变量的状态。

调用 ContextCleaner 的 <<start, start>> 时会启动 Spark Context Cleaner 线程。

== [[listeners]][[attachListener]] CleanerListeners

ContextCleaner 允许通过 `attachListener` 方法注册 core:CleanerListener.md[CleanerListener]，以便在对象被清理时收到通知。

[source,scala]
----
attachListener(
  listener: CleanerListener): Unit
----

== [[doCleanupRDD]] doCleanupRDD 方法

[source, scala]
----
doCleanupRDD(
  rddId: Int,
  blocking: Boolean): Unit
----

doCleanupRDD……FIXME

ContextCleaner 的 <<keepCleaning, keepCleaning>> 处理 CleanRDD 时会调用 doCleanupRDD。

== [[keepCleaning]] keepCleaning 内部方法

[source, scala]
----
keepCleaning(): Unit
----

keepCleaning 会一直运行，直到调用 ContextCleaner 的 <<stop, stop>>。keepCleaning……FIXME

keepCleaning 会记录如下 DEBUG 日志：

[source,plaintext]
----
Got cleaning task [task]
----

keepCleaning 运行在 <<cleaningThread, Spark Context Cleaner 清理线程>>中。调用 ContextCleaner 的 <<start, start>> 时会启动该线程，且只启动一次。

== [[registerRDDCheckpointDataForCleanup]] registerRDDCheckpointDataForCleanup 方法

[source, scala]
----
registerRDDCheckpointDataForCleanup[T](
  rdd: RDD[_],
  parentId: Int): Unit
----

registerRDDCheckpointDataForCleanup……FIXME

在启用配置属性 configuration-properties.md#spark.cleaner.referenceTracking.cleanCheckpoints[spark.cleaner.referenceTracking.cleanCheckpoints] 的情况下调用 ContextCleaner 的 <<doCheckpoint, doCheckpoint>> 时，会使用 registerRDDCheckpointDataForCleanup。

== [[registerBroadcastForCleanup]] registerBroadcastForCleanup 方法

[source, scala]
----
registerBroadcastForCleanup[T](
  broadcast: Broadcast[T]): Unit
----

registerBroadcastForCleanup……FIXME

使用 SparkContext SparkContext.md#broadcast[创建广播变量]时会使用 registerBroadcastForCleanup。

== [[registerRDDForCleanup]] registerRDDForCleanup 方法

[source, scala]
----
registerRDDForCleanup(
  rdd: RDD[_]): Unit
----

registerRDDForCleanup……FIXME

rdd:RDD.md#persist[RDD.persist] 操作会使用 registerRDDForCleanup。

== [[registerAccumulatorForCleanup]] registerAccumulatorForCleanup 方法

[source, scala]
----
registerAccumulatorForCleanup(
  a: AccumulatorV2[_, _]): Unit
----

registerAccumulatorForCleanup……FIXME

调用 AccumulatorV2 的 register 时会使用 registerAccumulatorForCleanup。

== [[stop]] 停止 ContextCleaner

[source, scala]
----
stop(): Unit
----

stop……FIXME

调用 SparkContext 的 SparkContext.md#stop[stop] 时会使用 stop。

== [[start]] 启动 ContextCleaner

[source, scala]
----
start(): Unit
----

start 启动<<cleaningThread, 清理线程>>，并按配置属性 configuration-properties.md#spark.cleaner.periodicGC.interval[spark.cleaner.periodicGC.interval] 指定的间隔，定期调用 `System.gc()` 请求 JVM 执行垃圾回收。

<<periodicGCService, periodicGCService 执行器服务>> 负责调度这项请求 JVM 执行垃圾回收的操作。

创建 [SparkContext](../SparkContext.md) 时会使用 `start`。

== [[periodicGCService]] periodicGCService 单线程执行器服务

periodicGCService 是一个名为 *context-cleaner-periodic-gc* 的内部单线程 {java-javadoc-url}/java/util/concurrent/ScheduledExecutorService.html[执行器服务]，用于请求 JVM 执行垃圾回收。

这项定期任务随 <<start, ContextCleaner 的启动>>而开始，随<<stop, 其停止>>而结束。

== [[registerShuffleForCleanup]] 注册待清理的 ShuffleDependency

[source, scala]
----
registerShuffleForCleanup(
  shuffleDependency: ShuffleDependency[_, _, _]): Unit
----

registerShuffleForCleanup 把给定的 [ShuffleDependency](../rdd/ShuffleDependency.md) 注册为待清理对象。

在内部，registerShuffleForCleanup 只是针对给定的 ShuffleDependency 执行 <<registerForCleanup, registerForCleanup>>。

创建 [ShuffleDependency](../rdd/ShuffleDependency.md) 时会使用 `registerShuffleForCleanup`。

== [[registerForCleanup]] 注册待清理的对象引用

[source, scala]
----
registerForCleanup(
  objectForCleanup: AnyRef,
  task: CleanupTask): Unit
----

registerForCleanup 把输入的 objectForCleanup 加入内部队列 <<referenceBuffer, referenceBuffer>>。

尽管输入 `objectForCleanup` 的类型是最宽泛的 `AnyRef`，它的实际类型是 `CleanupTaskWeakReference`，这是对 Java {java-javadoc-url}/java/lang/ref/WeakReference.html[java.lang.ref.WeakReference] 的自定义扩展。

调用 ContextCleaner 的 <<registerRDDForCleanup, registerRDDForCleanup>>、<<registerAccumulatorForCleanup, registerAccumulatorForCleanup>>、<<registerShuffleForCleanup, registerShuffleForCleanup>>、<<registerBroadcastForCleanup, registerBroadcastForCleanup>> 和 <<registerRDDCheckpointDataForCleanup, registerRDDCheckpointDataForCleanup>> 时，会使用 registerForCleanup。

== [[doCleanupShuffle]] 清理 Shuffle

[source, scala]
----
doCleanupShuffle(
  shuffleId: Int,
  blocking: Boolean): Unit
----

doCleanupShuffle 执行 shuffle 清理，即从当前的 scheduler:MapOutputTrackerMaster.md[MapOutputTrackerMaster] 和 storage:BlockManagerMaster.md[BlockManagerMaster] 中移除该 shuffle。doCleanupShuffle 还会通知 core:CleanerListener.md[CleanerListener]。

执行 doCleanupShuffle 时，其内部会记录如下 DEBUG 日志：

[source,plaintext]
----
Cleaning shuffle [id]
----

doCleanupShuffle 通过 core:SparkEnv.md[SparkEnv] 访问 core:SparkEnv.md#mapOutputTracker[MapOutputTracker]，以 scheduler:MapOutputTracker.md#unregisterShuffle[注销给定的 shuffle]。

doCleanupShuffle 通过 core:SparkEnv.md[SparkEnv] 访问 core:SparkEnv.md#blockManager[BlockManagerMaster]，以 storage:BlockManagerMaster.md#removeShuffle[移除给定 shuffleId 的 shuffle 数据块]。

doCleanupShuffle 通知所有已注册的 <<listeners, CleanerListener>>，告知它们 core:CleanerListener.md#shuffleCleaned[shuffle 已清理完毕]。

最后，doCleanupShuffle 会记录如下 DEBUG 日志：

[source,plaintext]
----
Cleaned shuffle [id]
----

发生任何异常时，doCleanupShuffle 会记录如下 ERROR 日志以及异常本身：

[source,plaintext]
----
Error cleaning shuffle [id]
----

请求 ContextCleaner <<keepCleaning, 清理 shuffle 引用>>时会使用 doCleanupShuffle。有意思的是，Spark MLlib 拟合 `ALSModel` 时也会使用它。

== [[logging]] 日志

为 `org.apache.spark.ContextCleaner` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

[source,plaintext]
----
log4j.logger.org.apache.spark.ContextCleaner=ALL
----

参见 spark-logging.md[日志]。

== [[internal-properties]] 内部属性

=== [[referenceBuffer]] referenceBuffer

=== [[referenceQueue]] referenceQueue
