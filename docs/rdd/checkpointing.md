# RDD 检查点 { #rdd-checkpointing }

*RDD 检查点* 是截断 [RDD 血缘图](lineage.md)，并把 RDD 保存到可靠的分布式文件系统（HDFS）或本地文件系统的过程。

检查点分为两类：

* [可靠检查点](#reliable-checkpointing)：把实际的 RDD 中间数据保存到可靠的分布式文件系统（例如 Hadoop DFS）
* [本地检查点](#local-checkpointing)：把数据保存到本地文件系统

何时以及如何用方法 `RDD.checkpoint()` 设置检查点，由 Spark 应用程序开发者决定。

使用检查点之前，Spark 开发者必须用方法 `SparkContext.setCheckpointDir(directory: String)` 设置检查点目录。

## 可靠检查点 { #reliable-checkpointing }

调用 `SparkContext.setCheckpointDir(directory: String)` 设置 *检查点目录*，即保存 RDD 检查点的目录。如果在集群上运行，`directory` 必须是 HDFS 路径。原因是 driver 可能会尝试从它自己的本地文件系统重建已生成检查点的 RDD，而这是不对的，因为检查点文件实际上位于 executor 所在的机器上。

调用 `RDD.checkpoint()` 可以把 RDD 标记为需要设置检查点。Spark 会将该 RDD 保存到检查点目录中的文件里，并移除对其父 RDD 的所有引用。必须在该 RDD 上执行任何作业之前调用这个函数。

!!! note

    强烈建议把要设置检查点的 RDD 持久化在内存中，否则把它保存到文件时需要重新计算。

在已生成检查点的 RDD 上调用行动操作时，会记录如下 INFO 日志：

```
Done checkpointing RDD 5 to [path], new parent is RDD [id]
```

## 本地检查点 { #local-checkpointing }

[localCheckpoint](RDD.md#localCheckpoint) 可以截断 [RDD 血缘图](lineage.md)，同时跳过把物化数据复制到可靠分布式文件系统这一代价高昂的步骤。

这对于血缘关系很长、需要定期截断血缘关系的 RDD 很有用，例如 GraphX 中的 RDD。

本地检查点以牺牲容错性为代价换取性能。

!!! note

    不会使用通过 `SparkContext.setCheckpointDir` 设置的检查点目录。

## 演示 { #demo }

```text
val rdd = sc.parallelize(0 to 9)

scala> rdd.checkpoint
org.apache.spark.SparkException: Checkpoint directory has not been set in the SparkContext
  at org.apache.spark.rdd.RDD.checkpoint(RDD.scala:1599)
  ... 49 elided

sc.setCheckpointDir("/tmp/rdd-checkpoint")

// Creates a subdirectory for this SparkContext
$ ls /tmp/rdd-checkpoint/
fc21e1d1-3cd9-4d51-880f-58d1dd07f783

// Mark the RDD to checkpoint at the earliest action
rdd.checkpoint

scala> println(rdd.getCheckpointFile)
Some(file:/tmp/rdd-checkpoint/fc21e1d1-3cd9-4d51-880f-58d1dd07f783/rdd-2)

scala> println(ns.id)
2

scala> println(rdd.getNumPartitions)
16

rdd.count

// Check out the checkpoint directory
// You should find a directory for the checkpointed RDD, e.g. rdd-2
// The number of part-000* files is exactly the number of partitions
$ ls -ltra /tmp/rdd-checkpoint/fc21e1d1-3cd9-4d51-880f-58d1dd07f783/rdd-2/part-000* | wc -l
      16
```
