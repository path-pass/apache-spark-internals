# BlockStoreShuffleReader

`BlockStoreShuffleReader[K, C]` 是一种 [ShuffleReader](ShuffleReader.md)，键类型为 `K`，值类型为 `C`。

## 创建实例 { #creating-instance }

创建 `BlockStoreShuffleReader` 需要以下参数：

* <span id="handle"> [BaseShuffleHandle](BaseShuffleHandle.md)
* <span id="blocksByAddress"> 按[地址](../storage/BlockManagerId.md)分组的[数据块](../storage/BlockId.md)（`Iterator[(BlockManagerId, Seq[(BlockId, Long, Int)])]`）
* <span id="context"> [TaskContext](../scheduler/TaskContext.md)
* <span id="readMetrics"> [ShuffleReadMetricsReporter](ShuffleReadMetricsReporter.md)
* <span id="serializerManager"> [SerializerManager](../serializer/SerializerManager.md)
* <span id="blockManager"> [BlockManager](../storage/BlockManager.md)
* <span id="mapOutputTracker"> [MapOutputTracker](../scheduler/MapOutputTracker.md)
* <span id="shouldBatchFetch"> `shouldBatchFetch` 标志（默认：`false`）

以下情况会创建 `BlockStoreShuffleReader`：

* 从 `SortShuffleManager` 获取与给定 `ShuffleHandle` 和 reduce 分区范围对应的 [ShuffleReader](SortShuffleManager.md#getReader) 时

## 为 reduce 任务读取合并后的记录 { #read }

??? note "ShuffleReader"

    ```scala
    read(): Iterator[Product2[K, C]]
    ```

    `read` 是 [ShuffleReader](ShuffleReader.md#read) 抽象的一部分。

`read` 创建一个 [ShuffleBlockFetcherIterator](../storage/ShuffleBlockFetcherIterator.md)。

`read`……FIXME

### fetchContinuousBlocksInBatch { #fetchContinuousBlocksInBatch }

```scala
fetchContinuousBlocksInBatch: Boolean
```

`fetchContinuousBlocksInBatch` 读取以下配置属性，以判断能否批量拉取连续的 shuffle 数据块：

* [spark.io.encryption.enabled](../configuration-properties.md#spark.io.encryption.enabled)
* [spark.shuffle.compress](../configuration-properties.md#spark.shuffle.compress)
* [spark.shuffle.useOldFetchProtocol](../configuration-properties.md#spark.shuffle.useOldFetchProtocol)
* 这个 [BaseShuffleHandle](#handle) 所关联的 [ShuffleDependency](BaseShuffleHandle.md#dependency) 所用 [Serializer](../rdd/ShuffleDependency.md#serializer) 的 [supportsRelocationOfSerializedObjects](../serializer/Serializer.md#supportsRelocationOfSerializedObjects)

请求批量拉取连续的 shuffle 数据块，但当前配置不满足条件时，`fetchContinuousBlocksInBatch` 会记录如下 DEBUG 日志：

```text
The feature tag of continuous shuffle block fetching is set to true, but
we can not enable the feature because other conditions are not satisfied.
Shuffle compress: [compressed], serializer relocatable: [serializerRelocatable],
codec concatenation: [codecConcatenation], use old shuffle fetch protocol:
[useOldFetchProtocol], io encryption: [ioEncryption].
```

<!---
## 待审校

## 为 reduce 任务读取合并后的记录 { #read }

在内部，`read` 首先[创建一个 `ShuffleBlockFetcherIterator`](../storage/ShuffleBlockFetcherIterator.md#creating-instance)（传入 Spark 属性 spark.reducer.maxSizeInFlight、spark.reducer.maxReqsInFlight 和 spark.shuffle.detectCorrupt 的值）。

!!! note

    `read` 使用 [`MapOutputTracker` 查找持有 shuffle 数据块的 BlockManager 及数据块大小](../scheduler/MapOutputTracker.md#getMapSizesByExecutorId)，以此创建 `ShuffleBlockFetcherIterator`。

`read` 使用 [ShuffleDependency 的 `Serializer`](../rdd/ShuffleDependency.md#serializer) 创建一个新的 [SerializerInstance](../serializer/SerializerInstance.md)。

`read` 对每个 shuffle 数据块流执行 `deserializeStream`，创建一个键值对迭代器。

每读取一条记录，`read` 都会更新[任务上下文的任务指标](../scheduler/TaskContext.md#taskMetrics)。

!!! note

    `read` 使用 `CompletionIterator`（统计读取的记录数）和 [InterruptibleIterator](../InterruptibleIterator.md)（支持任务取消）。

如果 [`ShuffleDependency` 定义了 `Aggregator`](../rdd/ShuffleDependency.md#aggregator)，`read` 会把当前迭代器包装在一个新的迭代器中：[启用 `mapSideCombine`](../rdd/ShuffleDependency.md#mapSideCombine) 时由 [Aggregator.combineCombinersByKey](../rdd/Aggregator.md#combineCombinersByKey) 定义，否则由 [Aggregator.combineValuesByKey](../rdd/Aggregator.md#combineValuesByKey) 定义。

!!! note

    如果 [`ShuffleDependency` 没有定义 `Aggregator`](../rdd/ShuffleDependency.md#aggregator) 却[启用了 `mapSideCombine` 标志](../rdd/ShuffleDependency.md#mapSideCombine)，`run` 会报告异常。

如果 `ShuffleDependency` 定义了 [keyOrdering](../rdd/ShuffleDependency.md#keyOrdering)，`run` 会执行以下操作：

1. [创建一个 `ExternalSorter`](ExternalSorter.md#creating-instance)
2. 把所有记录[插入](ExternalSorter.md#insertAll)该 `ExternalSorter`
3. 更新上下文中的 `TaskMetrics`
4. 返回该 `ExternalSorter` 的 `CompletionIterator`
-->
