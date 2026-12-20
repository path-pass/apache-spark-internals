# RDDCheckpointData { #rddcheckpointdata }

*RDDCheckpointData* 是 RDD 检查点相关信息的抽象。

== [[implementations]] 可用的 RDDCheckpointData

[cols="30,70",options="header",width="100%"]
|===
| RDDCheckpointData
| 描述

| rdd:LocalRDDCheckpointData.md[LocalRDDCheckpointData]
| [[LocalRDDCheckpointData]]

| rdd:ReliableRDDCheckpointData.md[ReliableRDDCheckpointData]
| [[ReliableRDDCheckpointData]] [可靠检查点](checkpointing.md#reliable-checkpointing)

|===

== [[creating-instance]] 创建实例

创建 RDDCheckpointData 需要以下参数：

* [[rdd]] rdd:RDD.md[RDD]

== [[Serializable]] 作为 Serializable 的 RDDCheckpointData

RDDCheckpointData 实现了 java.io.Serializable。

== [[cpState]] 状态

* [[Initialized]] Initialized

* [[CheckpointingInProgress]] CheckpointingInProgress

* [[Checkpointed]] Checkpointed

== [[checkpoint]] 为 RDD 设置检查点

[source, scala]
----
checkpoint(): CheckpointRDD[T]
----

只有处于 <<Initialized, Initialized>> 状态时，checkpoint 才会把<<cpState, 状态>>改为 <<CheckpointingInProgress, CheckpointingInProgress>>。否则，checkpoint 什么也不做，直接返回。

checkpoint 调用 <<doCheckpoint, doCheckpoint>>，得到一个 CheckpointRDD，并将其保存在内部字段 <<cpRDD, cpRDD>> 中。

checkpoint 把<<cpState, 状态>>改为 <<Checkpointed, Checkpointed>>。

最后，checkpoint 调用给定 <<rdd, RDD>> 的 rdd:RDD.md#markCheckpointed[markCheckpointed]。

调用 RDD 的 rdd:RDD.md#doCheckpoint[doCheckpoint] 时，会使用 checkpoint。

== [[doCheckpoint]] 方法 doCheckpoint

[source, scala]
----
doCheckpoint(): CheckpointRDD[T]
----

请求 RDDCheckpointData <<checkpoint, 为 RDD 设置检查点>>时，会使用 doCheckpoint。
