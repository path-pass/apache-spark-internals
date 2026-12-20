# LocalRDDCheckpointData { #localrddcheckpointdata }

`LocalRDDCheckpointData` 是一种 [RDDCheckpointData](RDDCheckpointData.md)。

## 创建实例 { #creating-instance }

创建 `LocalRDDCheckpointData` 需要以下参数：

* <span id="rdd"> [RDD](RDD.md)

以下情况会创建 `LocalRDDCheckpointData`：

* 调用 `RDD` 的 [localCheckpoint](RDD.md#localCheckpoint) 时

## <span id="doCheckpoint"> doCheckpoint { #docheckpoint }

```scala
doCheckpoint(): CheckpointRDD[T]
```

`doCheckpoint` 是 [RDDCheckpointData](RDDCheckpointData.md#doCheckpoint) 抽象的一部分。

`doCheckpoint` 用 [RDD](#rdd) 创建一个 [LocalCheckpointRDD](LocalCheckpointRDD.md)。`doCheckpoint` 会在 [BlockManagerMaster](../storage/BlockManagerMaster.md#contains) 中检查各分区的 [RDDBlockId](../storage/BlockId.md#RDDBlockId) 是否可用，并触发对所有缺失分区的缓存。

!!! important "额外的 Spark 作业"
    如果有缺失的分区（`RDDBlockId`），`doCheckpoint` 会请求 `SparkContext` 用该 `RDD` 和缺失的分区[运行一个 Spark 作业](../SparkContext.md#runJob)。

`doCheckpoint` 确保该 `RDD` 的 [StorageLevel](RDD.md#getStorageLevel) [启用了磁盘存储](../storage/StorageLevel.md#useDisk)（也可以同时使用其他存储介质）。否则，`doCheckpoint` 会抛出 `AssertionError`：

```text
Storage level [level] is not appropriate for local checkpointing
```
