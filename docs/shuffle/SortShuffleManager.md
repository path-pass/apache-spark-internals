# SortShuffleManager { #sortshufflemanager }

`SortShuffleManager` 是 Apache Spark 中默认且唯一的 [ShuffleManager](ShuffleManager.md)（简称 `sort` 或 `tungsten-sort`）。

![SortShuffleManager 与 SparkEnv（driver 和 executor）](../images/shuffle/SortShuffleManager.png)

## 创建实例 { #creating-instance }

创建 `SortShuffleManager` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)

在 Spark 应用程序生命周期之初，driver 和 executor 上[创建](../SparkEnv.md#ShuffleManager) `SparkEnv` 时都会创建 `SortShuffleManager`。

## <span id="taskIdMapsForShuffle"> taskIdMapsForShuffle 注册表 { #taskidmapsforshuffle-registry }

```scala
taskIdMapsForShuffle: ConcurrentHashMap[Int, OpenHashSet[Long]]
```

`SortShuffleManager` 使用内部注册表 `taskIdMapsForShuffle` 按 shuffle 跟踪任务（尝试）ID。

从 `SortShuffleManager` 获取某个分区和 `ShuffleHandle` 对应的 [ShuffleWriter](#getWriter) 时，会添加新的 shuffle 及其任务 ID。

请求 `SortShuffleManager` [注销 shuffle](#unregisterShuffle) 时，会移除该 shuffle ID 及其关联的任务 ID。

## <span id="getWriter"> 获取分区和 ShuffleHandle 的 ShuffleWriter { #getting-shufflewriter-for-partition-and-shufflehandle }

```scala
getWriter[K, V](
  handle: ShuffleHandle,
  mapId: Int,
  context: TaskContext): ShuffleWriter[K, V]
```

如果尚未注册，`getWriter` 会按 [shuffleId](ShuffleHandle.md#shuffleId) 和 [numMaps](BaseShuffleHandle.md#numMaps) 把给定的 [ShuffleHandle](ShuffleHandle.md) 注册到内部注册表 [taskIdMapsForShuffle](#taskIdMapsForShuffle) 中。

!!! note
    `getWriter` 要求输入的 `ShuffleHandle` 是 [BaseShuffleHandle](BaseShuffleHandle.md)。此外，在三种情况中的两种里，`getWriter` 要求它是更专用的 [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)。

然后，`getWriter` 根据给定 `ShuffleHandle` 的类型创建新的 `ShuffleWriter`。

ShuffleHandle | ShuffleWriter
--------------|--------------
[SerializedShuffleHandle](SerializedShuffleHandle.md) | [UnsafeShuffleWriter](UnsafeShuffleWriter.md)
[BypassMergeSortShuffleHandle](BypassMergeSortShuffleHandle.md) | [BypassMergeSortShuffleWriter](BypassMergeSortShuffleWriter.md)
[BaseShuffleHandle](BaseShuffleHandle.md) | [SortShuffleWriter](SortShuffleWriter.md)

`getWriter` 是 [ShuffleManager](ShuffleManager.md#getWriter) 抽象的一部分。

## <span id="shuffleExecutorComponents"> ShuffleExecutorComponents { #shuffleexecutorcomponents }

```scala
shuffleExecutorComponents: ShuffleExecutorComponents
```

`SortShuffleManager` 定义了内部字段 `shuffleExecutorComponents`，用于保存一个 [ShuffleExecutorComponents](ShuffleExecutorComponents.md)。

以下情况会使用 `shuffleExecutorComponents`：

* 从 `SortShuffleManager` 获取 [ShuffleWriter](#getWriter) 时

### <span id="loadShuffleExecutorComponents"> loadShuffleExecutorComponents { #loadshuffleexecutorcomponents }

```scala
loadShuffleExecutorComponents(
  conf: SparkConf): ShuffleExecutorComponents
```

`loadShuffleExecutorComponents` [加载 ShuffleDataIO](ShuffleDataIOUtils.md#loadShuffleDataIO)，再从中获取 [ShuffleExecutorComponents](ShuffleDataIO.md#executor)。

`loadShuffleExecutorComponents` 会先让 `ShuffleExecutorComponents` 完成[初始化](ShuffleExecutorComponents.md#initializeExecutor)，再将其返回。

## <span id="registerShuffle"> 为 ShuffleDependency 创建 ShuffleHandle { #creating-shufflehandle-for-shuffledependency }

```scala
registerShuffle[K, V, C](
  shuffleId: Int,
  dependency: ShuffleDependency[K, V, C]): ShuffleHandle
```

`registerShuffle` 是 [ShuffleManager](ShuffleManager.md#registerShuffle) 抽象的一部分。

`registerShuffle` 为给定的 [ShuffleDependency](../rdd/ShuffleDependency.md) 创建一个新的 [ShuffleHandle](ShuffleHandle.md)，其具体类型如下：

1. 当 [shouldBypassMergeSort](SortShuffleWriter.md#shouldBypassMergeSort) 条件成立时，创建 [BypassMergeSortShuffleHandle](BypassMergeSortShuffleHandle.md)（使用 `ShuffleDependency[K, V, V]`）

2. 当 [canUseSerializedShuffle](#canUseSerializedShuffle) 条件成立时，创建 [SerializedShuffleHandle](SerializedShuffleHandle.md)（使用 `ShuffleDependency[K, V, V]`）

3. [BaseShuffleHandle](BaseShuffleHandle.md)

### <span id="canUseSerializedShuffle"> SerializedShuffleHandle 的使用条件 { #serializedshufflehandle-requirements }

```scala
canUseSerializedShuffle(
  dependency: ShuffleDependency[_, _, _]): Boolean
```

当给定的 [ShuffleDependency](../rdd/ShuffleDependency.md) 满足以下全部条件时，`canUseSerializedShuffle` 为 `true`：

1. 给定 `ShuffleDependency` 的 [Serializer](../rdd/ShuffleDependency.md#serializer) [支持序列化对象重定位](../serializer/Serializer.md#supportsRelocationOfSerializedObjects)

1. 给定 `ShuffleDependency` 的 [mapSideCombine](../rdd/ShuffleDependency.md#mapSideCombine) 标志为 `false`

1. 给定 `ShuffleDependency` 所用 [Partitioner](../rdd/ShuffleDependency.md#partitioner) 的[分区数](../rdd/Partitioner.md#numPartitions)不超过[支持的最大值](#MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE)

以上条件全部满足时，`canUseSerializedShuffle` 会记录如下 DEBUG 日志：

```text
Can use serialized shuffle for shuffle [shuffleId]
```

否则，`canUseSerializedShuffle` 为 `false`，并根据未满足的条件记录以下 DEBUG 日志之一：

```text
Can't use serialized shuffle for shuffle [id] because the serializer, [name], does not support object relocation
```

```text
Can't use serialized shuffle for shuffle [id] because we need to do map-side aggregation
```

```text
Can't use serialized shuffle for shuffle [id] because it has more than [number] partitions
```

以下情况会使用 `canUseSerializedShuffle`：

* 请求 `SortShuffleManager` [注册 shuffle（并创建 ShuffleHandle）](#registerShuffle)时

## <span id="MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE"> 序列化模式下分区标识符的最大数量 { #maximum-number-of-partition-identifiers-for-serialized-mode }

`SortShuffleManager` 定义了内部常量 `MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE`，值为 `(1 << 24)`（`16777216`），表示 shuffle 输出分区的最大数量。

以下情况会使用 `MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE`：

* [创建](UnsafeShuffleWriter.md) `UnsafeShuffleWriter` 时
* 使用 `SortShuffleManager` 工具[检查 SerializedShuffleHandle 的使用条件](#canUseSerializedShuffle)时
* 使用 `ShuffleExchangeExec`（[Spark SQL]({{ book.spark_sql }}/physical-operators/ShuffleExchangeExec)）工具执行 `needToCopyObjectsBeforeShuffle` 时

## <span id="shuffleBlockResolver"> 创建 ShuffleBlockResolver { #creating-shuffleblockresolver }

```scala
shuffleBlockResolver: IndexShuffleBlockResolver
```

`shuffleBlockResolver` 是 [ShuffleManager](ShuffleManager.md#shuffleBlockResolver) 抽象的一部分。

`shuffleBlockResolver` 是一个 [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)，与这个 [SortShuffleManager](#creating-instance) 同时创建。

## <span id="unregisterShuffle"> 注销 Shuffle { #unregistering-shuffle }

```scala
unregisterShuffle(
  shuffleId: Int): Boolean
```

`unregisterShuffle` 是 [ShuffleManager](ShuffleManager.md#unregisterShuffle) 抽象的一部分。

`unregisterShuffle` 从内部注册表 [taskIdMapsForShuffle](#taskIdMapsForShuffle) 中移除给定的 `shuffleId`。

如果找到并成功移除了该 `shuffleId`，`unregisterShuffle` 会针对每个 `mapTaskId`（为该 shuffle 产生输出的 mapper）请求 [IndexShuffleBlockResolver](#shuffleBlockResolver) [删除 shuffle 索引文件和数据文件](IndexShuffleBlockResolver.md#removeDataByMap)。

`unregisterShuffle` 总是返回 `true`。

## <span id="getReader"> 获取 ShuffleHandle 的 ShuffleReader { #getting-shufflereader-for-shufflehandle }

```scala
getReader[K, C](
  handle: ShuffleHandle,
  startMapIndex: Int,
  endMapIndex: Int,
  startPartition: Int,
  endPartition: Int,
  context: TaskContext,
  metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C]
```

`getReader` 是 [ShuffleManager](ShuffleManager.md#getReader) 抽象的一部分。

`getReader` 通过 [SparkEnv](../SparkEnv.md#mapOutputTracker) 获取 [MapOutputTracker](../scheduler/MapOutputTracker.md)，再以给定 [ShuffleHandle](ShuffleHandle.md) 的 `shuffleId` 为参数调用其 [getMapSizesByExecutorId](../scheduler/MapOutputTracker.md#getMapSizesByExecutorId)。

最后，`getReader` 创建一个新的 [BlockStoreShuffleReader](BlockStoreShuffleReader.md)。

## <span id="stop"> 停止 ShuffleManager { #stopping-shufflemanager }

```scala
stop(): Unit
```

`stop` 是 [ShuffleManager](ShuffleManager.md#stop) 抽象的一部分。

`stop` 调用 [IndexShuffleBlockResolver](#shuffleBlockResolver) 的 [stop](IndexShuffleBlockResolver.md#stop)。

## 日志 { #logging }

为 `org.apache.spark.shuffle.sort.SortShuffleManager` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.shuffle.sort.SortShuffleManager=ALL
```

参见[日志](../spark-logging.md)。
