# ReliableRDDCheckpointData { #reliablerddcheckpointdata }

`ReliableRDDCheckpointData` 是用于[可靠检查点](checkpointing.md#reliable-checkpointing)的 [RDDCheckpointData](RDDCheckpointData.md)。

## 创建实例 { #creating-instance }

创建 ReliableRDDCheckpointData 需要以下参数：

* <span id="rdd"></span> [`RDD[T]`](RDD.md)

算子 [RDD.checkpoint](RDD.md#checkpoint) 会创建 ReliableRDDCheckpointData。

## <span id="checkpointPath"></span>检查点目录 { #cpDir }

ReliableRDDCheckpointData 会在[应用程序范围的检查点目录](../SparkContext.md#checkpointDir)下创建一个子目录，用于为给定的 [RDD](#rdd) [设置检查点](#doCheckpoint)。

子目录的名称使用 [RDD](#rdd) 的[唯一标识符](RDD.md)：

```text
rdd-[id]
```

## 为 RDD 设置检查点 { #doCheckpoint }

```scala
doCheckpoint(): CheckpointRDD[T]
```

doCheckpoint 把 [RDD](#rdd) [写入](ReliableCheckpointRDD.md#writeRDDToCheckpointDirectory)[检查点目录](#cpDir)（这会创建一个新的 RDD）。

启用配置属性 [spark.cleaner.referenceTracking.cleanCheckpoints](../configuration-properties.md) 时，doCheckpoint 会针对新 RDD 调用 [ContextCleaner](../SparkContext.md) 的 [registerRDDCheckpointDataForCleanup](../core/ContextCleaner.md#registerRDDCheckpointDataForCleanup)。

最后，doCheckpoint 记录如下 INFO 日志，并返回新的 RDD。

```text
Done checkpointing RDD [id] to [cpDir], new parent is RDD [id]
```

doCheckpoint 是 [RDDCheckpointData](RDDCheckpointData.md#doCheckpoint) 抽象的一部分。
