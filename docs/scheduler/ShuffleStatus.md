# ShuffleStatus { #shufflestatus }

`ShuffleStatus` 是一个注册表，保存 [ShuffleMapStage](ShuffleMapStage.md) [每个分区的 MapStatus](#mapStatuses)。

[MapOutputTrackerMaster](MapOutputTrackerMaster.md#shuffleStatuses) 会使用 `ShuffleStatus`。

## 创建实例 { #creating-instance }

创建 `ShuffleStatus` 需要以下参数：

* <span id="numPartitions"> 分区数（指 [ShuffleMapStage](ShuffleMapStage.md) 的 [ShuffleDependency](ShuffleMapStage.md#shuffleDep) 所关联的 [RDD](../rdd/ShuffleDependency.md#rdd) 的分区数）

以下情况会创建 `ShuffleStatus`：

* `DAGScheduler` [创建 ShuffleMapStage](DAGScheduler.md#createShuffleMapStage) 的过程中，请求 `MapOutputTrackerMaster` [注册 shuffle](MapOutputTrackerMaster.md#registerShuffle) 时

## <span id="mapStatuses"> 每个分区的 MapStatus { #mapstatuses-per-partition }

[创建](#creating-instance) `ShuffleStatus` 时，会根据 [numPartitions](#numPartitions) 创建内部注册表 `mapStatuses`，按分区保存 [MapStatus](MapStatus.md)。

缺失分区是指没有 `MapStatus` 的分区（以分区 ID 为下标的数组元素为 `null`），可以通过 [findMissingPartitions](#findMissingPartitions) 查询。

初始时，`mapStatuses` 中所有分区对应的元素均为 `null`，因此所有分区都处于缺失（尚未计算）状态。

在 [addMapOutput](#addMapOutput) 和 [updateMapOutput](#updateMapOutput) 中会添加新的 `MapStatus`。

在 [removeMapOutput](#removeMapOutput) 和 [removeOutputsByFilter](#removeOutputsByFilter) 中会移除 `MapStatus`（设为 `null`）。

可用 `MapStatus` 的数量由内部计数器 [_numAvailableMapOutputs](#_numAvailableMapOutputs) 跟踪。

以下情况会使用：

* [serializedMapStatus](#serializedMapStatus) 和 [withMapStatuses](#withMapStatuses)

## <span id="addMapOutput"> 注册 Shuffle Map 输出 { #registering-shuffle-map-output }

```scala
addMapOutput(
  mapIndex: Int,
  status: MapStatus): Unit
```

`addMapOutput` 把 [MapStatus](MapStatus.md) 添加到内部注册表 [mapStatuses](#mapStatuses) 中。

如果内部注册表 [mapStatuses](#mapStatuses) 中还没有 `mapIndex` 对应的 `MapStatus`，`addMapOutput` 会递增内部计数器 [_numAvailableMapOutputs](#_numAvailableMapOutputs)，并执行 [invalidateSerializedMapOutputStatusCache](#invalidateSerializedMapOutputStatusCache)。

以下情况会使用 `addMapOutput`：

* 调用 `MapOutputTrackerMaster` 的 [registerMapOutput](MapOutputTrackerMaster.md#registerMapOutput) 时

## <span id="removeMapOutput"> 注销 Shuffle Map 输出 { #deregistering-shuffle-map-output }

```scala
removeMapOutput(
  mapIndex: Int,
  bmAddress: BlockManagerId): Unit
```

`removeMapOutput`……FIXME

以下情况会使用 `removeMapOutput`：

* 调用 `MapOutputTrackerMaster` 的 [unregisterMapOutput](MapOutputTrackerMaster.md#unregisterMapOutput) 时

## <span id="findMissingPartitions"> 缺失分区 { #missing-partitions }

```scala
findMissingPartitions(): Seq[Int]
```

`findMissingPartitions`……FIXME

以下情况会使用 `findMissingPartitions`：

* 调用 `MapOutputTrackerMaster` 的 [findMissingPartitions](MapOutputTrackerMaster.md#findMissingPartitions) 时

## <span id="serializedMapStatus"> 序列化 Shuffle Map 输出状态 { #serializing-shuffle-map-output-statuses }

```scala
serializedMapStatus(
  broadcastManager: BroadcastManager,
  isLocal: Boolean,
  minBroadcastSize: Int,
  conf: SparkConf): Array[Byte]
```

`serializedMapStatus`……FIXME

以下情况会使用 `serializedMapStatus`：

* 请求 [MapOutputTrackerMaster](MapOutputTrackerMaster.md) 的 `MessageLoop` 发送 shuffle 的 map 输出位置时

## 日志 { #logging }

为 `org.apache.spark.ShuffleStatus` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.ShuffleStatus=ALL
```

参见[日志](../spark-logging.md)。
