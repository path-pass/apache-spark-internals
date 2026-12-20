# RDDCheckpointData { #rddcheckpointdata }

*RDDCheckpointData* 是 RDD 检查点相关信息的抽象。

## 可用的 RDDCheckpointData { #implementations }

| RDDCheckpointData | 描述 |
|---|---|
| [LocalRDDCheckpointData](LocalRDDCheckpointData.md) | <span id="LocalRDDCheckpointData"></span> |
| [ReliableRDDCheckpointData](ReliableRDDCheckpointData.md) | <span id="ReliableRDDCheckpointData"></span> [可靠检查点](checkpointing.md#reliable-checkpointing) |

## 创建实例 { #creating-instance }

创建 RDDCheckpointData 需要以下参数：

* <span id="rdd"></span> [RDD](RDD.md)

## 作为 Serializable 的 RDDCheckpointData { #Serializable }

RDDCheckpointData 实现了 java.io.Serializable。

## 状态 { #cpState }

* <span id="Initialized"></span> Initialized

* <span id="CheckpointingInProgress"></span> CheckpointingInProgress

* <span id="Checkpointed"></span> Checkpointed

## 为 RDD 设置检查点 { #checkpoint }

```scala
checkpoint(): CheckpointRDD[T]
```

只有处于 [Initialized](#Initialized) 状态时，checkpoint 才会把[状态](#cpState)改为 [CheckpointingInProgress](#CheckpointingInProgress)。否则，checkpoint 什么也不做，直接返回。

checkpoint 调用 [doCheckpoint](#doCheckpoint)，得到一个 CheckpointRDD，并将其保存在内部字段 cpRDD 中。

checkpoint 把[状态](#cpState)改为 [Checkpointed](#Checkpointed)。

最后，checkpoint 调用给定 [RDD](#rdd) 的 [markCheckpointed](RDD.md)。

调用 RDD 的 [doCheckpoint](RDD.md#doCheckpoint) 时，会使用 checkpoint。

## 方法 doCheckpoint { #doCheckpoint }

```scala
doCheckpoint(): CheckpointRDD[T]
```

请求 RDDCheckpointData [为 RDD 设置检查点](#checkpoint)时，会使用 doCheckpoint。
