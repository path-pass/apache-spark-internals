# MapStatus { #mapstatus }

`MapStatus` 是 [shuffle map 输出状态](#implementations)的[抽象](#contract)，包含[估计大小](#getSizeForBlock)、[位置](#location)和 [map ID](#mapId)。

`MapStatus` 是[执行 ShuffleMapTask](ShuffleMapTask.md#runTask) 的结果。

[ShuffleMapTask 成功执行完毕](ShuffleMapTask.md#runTask)后，会请求 `DAGScheduler` [处理 ShuffleMapTask 完成事件](DAGScheduler.md#handleTaskCompletion)，`DAGScheduler` 再请求 [MapOutputTrackerMaster](DAGScheduler.md#mapOutputTracker) [注册该 MapStatus](MapOutputTrackerMaster.md#registerMapOutput)。

## 契约 { #contract }

### <span id="getSizeForBlock"> 估计大小 { #estimated-size }

```scala
getSizeForBlock(
  reduceId: Int): Long
```

估计大小，单位为字节。

以下情况会使用：

* 从 `MapOutputTrackerMaster` 获取 [MapOutputStatistics](MapOutputTrackerMaster.md#getStatistics) 以及 [shuffle map 输出最多的位置](MapOutputTrackerMaster.md#getLocationsWithLargestOutputs)时
* 使用 `MapOutputTracker` 工具[转换 MapStatus](MapOutputTracker.md#convertMapStatuses) 时
* 执行 `OptimizeSkewedJoin`（[Spark SQL]({{ book.spark_sql }}/physical-optimizations/OptimizeSkewedJoin/)）物理优化时

### <span id="location"> 位置 { #location }

```scala
location: BlockManagerId
```

shuffle map 输出的 [BlockManagerId](../storage/BlockManagerId.md)，即 `ShuffleMapTask` 运行所在的 [BlockManager](../storage/BlockManager.md)，任务结果也保存在该处。

以下情况会使用：

* 调用 `ShuffleStatus` 的 [removeMapOutput](ShuffleStatus.md#removeMapOutput) 和 [removeOutputsByFilter](ShuffleStatus.md#removeOutputsByFilter) 时
* 从 `MapOutputTrackerMaster` 获取 [shuffle map 输出最多的位置](MapOutputTrackerMaster.md#getLocationsWithLargestOutputs)以及调用其 [getMapLocation](MapOutputTrackerMaster.md#getMapLocation) 时
* 使用 `MapOutputTracker` 工具[转换 MapStatus](MapOutputTracker.md#convertMapStatuses) 时
* 请求 `DAGScheduler` [处理 ShuffleMapTask 完成事件](DAGScheduler.md#handleTaskCompletion)时

### <span id="mapId"> Map ID { #map-id }

```scala
mapId: Long
```

shuffle map 输出的 map ID。

以下情况会使用：

* 使用 `MapOutputTracker` 工具[转换 MapStatus](MapOutputTracker.md#convertMapStatuses) 时

## 实现 { #implementations }

* [CompressedMapStatus](CompressedMapStatus.md)
* [HighlyCompressedMapStatus](HighlyCompressedMapStatus.md)

??? note "密封特质"
    `MapStatus` 是一个 Scala **密封特质**（sealed trait），这意味着它的所有实现都位于同一个编译单元，即同一个文件中。

## <span id="minPartitionsToUseHighlyCompressMapStatus"> spark.shuffle.minNumPartitionsToHighlyCompress { #sparkshuffleminnumpartitionstohighlycompress }

`MapStatus` 工具通过内部配置属性 [spark.shuffle.minNumPartitionsToHighlyCompress](../configuration-properties.md#spark.shuffle.minNumPartitionsToHighlyCompress) 指定[优先使用 HighlyCompressedMapStatus](#apply) 所需的 **最小分区数**。

## <span id="apply"> 创建 MapStatus { #creating-mapstatus }

```scala
apply(
  loc: BlockManagerId,
  uncompressedSizes: Array[Long],
  mapTaskId: Long): MapStatus
```

如果数组 `uncompressedSizes` 的长度超过阈值 [minPartitionsToUseHighlyCompressMapStatus](#minPartitionsToUseHighlyCompressMapStatus)，`apply` 创建 [HighlyCompressedMapStatus](HighlyCompressedMapStatus.md)；否则创建 [CompressedMapStatus](CompressedMapStatus.md)。

以下情况会使用 `apply`：

* 请求 `SortShuffleWriter` [写入记录](../shuffle/SortShuffleWriter.md#write)时
* 请求 `BypassMergeSortShuffleWriter` [写入记录](../shuffle/BypassMergeSortShuffleWriter.md#write)时
* 请求 `UnsafeShuffleWriter` [关闭资源并写出合并后的溢写文件](../shuffle/UnsafeShuffleWriter.md#closeAndWriteOutput)时
