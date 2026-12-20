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
## Review Me

=== [[read]] Reading Combined Records For Reduce Task

Internally, `read` first storage:ShuffleBlockFetcherIterator.md#creating-instance[creates a `ShuffleBlockFetcherIterator`] (passing in the values of <<spark_reducer_maxSizeInFlight, spark.reducer.maxSizeInFlight>>, <<spark_reducer_maxReqsInFlight, spark.reducer.maxReqsInFlight>> and <<spark_shuffle_detectCorrupt, spark.shuffle.detectCorrupt>> Spark properties).

NOTE: `read` uses scheduler:MapOutputTracker.md#getMapSizesByExecutorId[`MapOutputTracker` to find the BlockManagers with the shuffle blocks and sizes] to create `ShuffleBlockFetcherIterator`.

`read` creates a new serializer:SerializerInstance.md[SerializerInstance] (using [`Serializer` from ShuffleDependency](../rdd/ShuffleDependency.md#serializer)).

`read` creates a key/value iterator by `deserializeStream` every shuffle block stream.

`read` updates the [context task metrics](../scheduler/TaskContext.md#taskMetrics) for each record read.

NOTE: `read` uses `CompletionIterator` (to count the records read) and spark-InterruptibleIterator.md[InterruptibleIterator] (to support task cancellation).

If the [`ShuffleDependency` has an `Aggregator` defined](../rdd/ShuffleDependency.md#aggregator), `read` wraps the current iterator inside an iterator defined by [Aggregator.combineCombinersByKey](../rdd/Aggregator.md#combineCombinersByKey) (for [`mapSideCombine` enabled](../rdd/ShuffleDependency.md#mapSideCombine)) or [Aggregator.combineValuesByKey](../rdd/Aggregator.md#combineValuesByKey) otherwise.

NOTE: `run` reports an exception when [`ShuffleDependency` has no `Aggregator` defined](../rdd/ShuffleDependency.md#aggregator) with [`mapSideCombine` flag enabled](../rdd/ShuffleDependency.md#mapSideCombine).

For [keyOrdering](../rdd/ShuffleDependency.md#keyOrdering) defined in the `ShuffleDependency`, `run` does the following:

1. shuffle:ExternalSorter.md#creating-instance[Creates an `ExternalSorter`]
2. shuffle:ExternalSorter.md#insertAll[Inserts all the records] into the `ExternalSorter`
3. Updates context `TaskMetrics`
4. Returns a `CompletionIterator` for the `ExternalSorter`
-->
