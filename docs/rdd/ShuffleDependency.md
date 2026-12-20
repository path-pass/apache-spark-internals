---
tags:
  - DeveloperApi
---

# ShuffleDependency { #shuffledependency }

`ShuffleDependency` 是对[键值对 RDD](#rdd) 的 [ShuffleMapStage](../scheduler/ShuffleMapStage.md) 输出的一种 [Dependency](Dependency.md)。

`ShuffleDependency` 通过 [RDD](#rdd) 得知（map 端 / shuffle 前的）分区数，通过 [Partitioner](#partitioner) 得知（reduce 端 / shuffle 后的）分区数。

```scala
ShuffleDependency[K: ClassTag, V: ClassTag, C: ClassTag]
```

## 创建实例 { #creating-instance }

创建 `ShuffleDependency` 需要以下参数：

* <span id="_rdd"><span id="rdd"> [RDD](RDD.md) (`RDD[_ <: Product2[K, V]]`)
* [Partitioner](#partitioner)
* <span id="serializer"> [Serializer](../serializer/Serializer.md)（默认值：[SparkEnv.get.serializer](../SparkEnv.md#serializer)）
* <span id="keyOrdering"> 可选的键排序规则（默认值：未定义）
* 可选的 [Aggregator](#aggregator)
* [mapSideCombine](#mapSideCombine)
* [ShuffleWriteProcessor](#shuffleWriterProcessor)

以下情况会创建 `ShuffleDependency`：

* 获取 `CoGroupedRDD` 的 [dependencies](CoGroupedRDD.md#getDependencies) 时（针对分区器不同的 RDD）
* 获取 `ShuffledRDD` 的 [dependencies](ShuffledRDD.md#getDependencies) 时
* 请求物理算子 `ShuffleExchangeExec`（[Spark SQL]({{ book.spark_sql }}/physical-operators/ShuffleExchangeExec)）准备 `ShuffleDependency` 时

创建时，`ShuffleDependency` 会获取 [shuffle ID](../SparkContext.md#nextShuffleId)。

`ShuffleDependency` [向 ShuffleManager 注册自身](../shuffle/ShuffleManager.md#registerShuffle)，并获得一个 `ShuffleHandle`（即 [shuffleHandle](#shuffleHandle)）。`ShuffleDependency` 通过 [SparkEnv](../SparkEnv.md#shuffleManager) 访问 [ShuffleManager](../shuffle/ShuffleManager.md)。

最后，`ShuffleDependency` 向 [ContextCleaner](../core/ContextCleaner.md#registerShuffleForCleanup)（如已配置）和 [ShuffleDriverComponents](../shuffle/ShuffleDriverComponents.md#registerShuffle) 注册自身。

### <span id="aggregator"> Aggregator { #aggregator }

```scala
aggregator: Option[Aggregator[K, V, C]]
```

[创建](#creating-instance) `ShuffleDependency` 时可以传入一个 [map/reduce 端 Aggregator](Aggregator.md)。

`ShuffleDependency`（在[创建](#creating-instance)时）断言：打开标志 [mapSideCombine](#mapSideCombine) 时必须定义 `Aggregator`。

以下情况会使用 `aggregator`：

* 请求 `SortShuffleWriter` [写入记录](../shuffle/SortShuffleWriter.md#write)时（针对 map 任务）
* 请求 `BlockStoreShuffleReader` [读取记录](../shuffle/BlockStoreShuffleReader.md#read)时（针对 reduce 任务）

### <span id="mapSideCombine"> map 端部分聚合标志 { #map-size-partial-aggregation-flag }

`ShuffleDependency` 用标志 `mapSideCombine` 控制是否用 [Aggregator](#aggregator) 执行 **map 端部分聚合**（*map-side combine*）。

`mapSideCombine` 默认关闭（`false`），在 [ShuffledRDD](ShuffledRDD.md#mapSideCombine) 的某些用法中可以打开（`true`）。

打开该标志时，`ShuffleDependency` 要求可选的 [Aggregator](#aggregator) 确实已定义。

以下情况会使用 `mapSideCombine`：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](../shuffle/BlockStoreShuffleReader.md#read)时
* 请求 `SortShuffleManager` [注册 shuffle](../shuffle/SortShuffleManager.md#registerShuffle) 时
* 请求 `SortShuffleWriter` [写入记录](../shuffle/SortShuffleWriter.md#write)时

### <span id="partitioner"> Partitioner { #partitioner }

[创建](#creating-instance) `ShuffleDependency` 时需要传入一个 [Partitioner](Partitioner.md)。

`ShuffleDependency` 用该 `Partitioner` 对 shuffle 输出进行分区。

以下情况会使用该 `Partitioner`：

* 请求 `SortShuffleWriter` [写入记录](../shuffle/SortShuffleWriter.md#write)（并创建 [ExternalSorter](../shuffle/ExternalSorter.md)）时
* *其他*（FIXME）

### <span id="shuffleWriterProcessor"> ShuffleWriteProcessor { #shufflewriteprocessor }

[创建](#creating-instance) `ShuffleDependency` 时可以传入一个 [ShuffleWriteProcessor](../shuffle/ShuffleWriteProcessor.md)。

以下情况会使用该 `ShuffleWriteProcessor`：

* 调用 `ShuffleMapTask` 的 [runTask](../scheduler/ShuffleMapTask.md#runTask)（以便[将分区中的记录写入 shuffle 系统](../shuffle/ShuffleWriteProcessor.md#write)）时

## <span id="shuffleId"> Shuffle ID { #shuffle-id }

```scala
shuffleId: Int
```

`ShuffleDependency` 由应用程序范围内唯一的 **shuffle ID** 标识（在[创建](#creating-instance)时从 [SparkContext](../SparkContext.md#newShuffleId) 获取）。

## <span id="shuffleHandle"> ShuffleHandle { #shufflehandle }

[创建](#creating-instance)时，`ShuffleDependency` 会向 [ShuffleManager](../shuffle/ShuffleManager.md) [注册自身](../shuffle/ShuffleManager.md#registerShuffle)。

以下情况会使用该 `ShuffleHandle`：

* 请求 [CoGroupedRDD](CoGroupedRDD.md#compute)、[ShuffledRDD](ShuffledRDD.md#compute) 和 `ShuffledRowRDD`（[Spark SQL]({{ book.spark_sql }}/ShuffledRowRDD)）计算分区（以获取 `ShuffleDependency` 的 [ShuffleReader](../shuffle/ShuffleReader.md)）时
* 调用 `ShuffleMapTask` 的 [run](../scheduler/ShuffleMapTask.md#runTask)（以获取 ShuffleDependency 的 `ShuffleWriter`）时。
