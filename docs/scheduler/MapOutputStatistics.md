# MapOutputStatistics { #mapoutputstatistics }

`MapOutputStatistics` 保存一个 [map 阶段](#shuffleId)中[输出分区大小](#bytesByPartitionId)的统计信息。

`MapOutputStatistics` 是执行以下操作（目前都是内部 API）的结果：

* 调用 `SparkContext` 的 [submitMapStage](../SparkContext.md#submitMapStage)
* 调用 `DAGScheduler` 的 [submitMapStage](DAGScheduler.md#submitMapStage)

## 创建实例 { #creating-instance }

创建 `MapOutputStatistics` 需要以下参数：

* <span id="shuffleId"> [ShuffleDependency](../rdd/ShuffleDependency.md) 的 Shuffle ID
* <span id="bytesByPartitionId"> 输出分区大小（`Array[Long]`）

以下情况会创建 `MapOutputStatistics`：

* 从 `MapOutputTrackerMaster` 获取 [ShuffleDependency 的统计信息](MapOutputTrackerMaster.md#getStatistics)时
