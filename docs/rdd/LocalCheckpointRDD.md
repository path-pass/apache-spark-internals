# LocalCheckpointRDD { #localcheckpointrdd }

`LocalCheckpointRDD[T]` 是一种 [CheckpointRDD](CheckpointRDD.md)。

## 创建实例 { #creating-instance }

创建 `LocalCheckpointRDD` 需要以下参数：

* <span id="rdd"> [RDD](RDD.md)
* <span id="sc"> [SparkContext](../SparkContext.md)
* <span id="rddId"> RDD ID
* <span id="numPartitions"> 分区数

以下情况会创建 `LocalCheckpointRDD`：

* 调用 `LocalRDDCheckpointData` 的 [doCheckpoint](LocalRDDCheckpointData.md#doCheckpoint) 时

## <span id="getPartitions"> 分区 { #partitions }

```scala
getPartitions: Array[Partition]
```

`getPartitions` 是 [RDD](RDD.md#getPartitions) 抽象的一部分。

`getPartitions` 为每个输入分区（索引）创建一个 `CheckpointRDDPartition`。

## <span id="compute"> 计算分区 { #computing-partition }

```scala
compute(
  partition: Partition,
  context: TaskContext): Iterator[T]
```

`compute` 是 [RDD](RDD.md#compute) 抽象的一部分。

`compute` 只是抛出一个 `SparkException`（其中说明了原因）：

```text
Checkpoint block [RDDBlockId] not found! Either the executor
that originally checkpointed this partition is no longer alive, or the original RDD is
unpersisted. If this problem persists, you may consider using `rdd.checkpoint()`
instead, which is slower than local checkpointing but more fault-tolerant."
```
