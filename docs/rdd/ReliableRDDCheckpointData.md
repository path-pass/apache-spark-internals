# ReliableRDDCheckpointData { #reliablerddcheckpointdata }

`ReliableRDDCheckpointData` 是用于[可靠检查点](checkpointing.md#reliable-checkpointing)的 [RDDCheckpointData](RDDCheckpointData.md)。

## 创建实例 { #creating-instance }

创建 ReliableRDDCheckpointData 需要以下参数：

* [[rdd]] rdd:RDD.md[++RDD[T]++]

算子 rdd:RDD.md#checkpoint[RDD.checkpoint] 会创建 ReliableRDDCheckpointData。

== [[cpDir]][[checkpointPath]] 检查点目录

ReliableRDDCheckpointData 会在 SparkContext.md#checkpointDir[应用程序范围的检查点目录]下创建一个子目录，用于为给定的 <<rdd, RDD>> <<doCheckpoint, 设置检查点>>。

子目录的名称使用 <<rdd, RDD>> 的 rdd:RDD.md#id[唯一标识符]：

[source,plaintext]
----
rdd-[id]
----

== [[doCheckpoint]] 为 RDD 设置检查点

[source, scala]
----
doCheckpoint(): CheckpointRDD[T]
----

doCheckpoint 把 <<rdd, RDD>> rdd:ReliableCheckpointRDD.md#writeRDDToCheckpointDirectory[写入]<<cpDir, 检查点目录>>（这会创建一个新的 RDD）。

启用配置属性 configuration-properties.md#spark.cleaner.referenceTracking.cleanCheckpoints[spark.cleaner.referenceTracking.cleanCheckpoints] 时，doCheckpoint 会针对新 RDD 调用 SparkContext.md#cleaner[ContextCleaner] 的 core:ContextCleaner.md#registerRDDCheckpointDataForCleanup[registerRDDCheckpointDataForCleanup]。

最后，doCheckpoint 记录如下 INFO 日志，并返回新的 RDD。

[source,plaintext]
----
Done checkpointing RDD [id] to [cpDir], new parent is RDD [id]
----

doCheckpoint 是 rdd:RDDCheckpointData.md#doCheckpoint[RDDCheckpointData] 抽象的一部分。
