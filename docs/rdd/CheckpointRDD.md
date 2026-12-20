# CheckpointRDD { #checkpointrdd }

`CheckpointRDD` 扩展了 [RDD](RDD.md) 抽象，供需要从存储中恢复检查点数据的 [RDD](#implementations) 使用。

`CheckpointRDD` 不能再次设置检查点（[doCheckpoint](RDD.md#doCheckpoint)、[checkpoint](RDD.md#checkpoint) 和 [localCheckpoint](RDD.md#localCheckpoint) 都只是空操作）。

[getPartitions](RDD.md#getPartitions) 和 [compute](RDD.md#compute) 会抛出 `NotImplementedError`，应由各[实现](#implementations)覆盖。

## 实现 { #implementations }

* [LocalCheckpointRDD](LocalCheckpointRDD.md)
* [ReliableCheckpointRDD](ReliableCheckpointRDD.md)
