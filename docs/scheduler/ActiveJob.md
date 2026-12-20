# ActiveJob { #activejob }

`ActiveJob`（*作业*、*由行动操作触发的作业*）是提交给 [DAGScheduler](DAGScheduler.md) 执行的顶层工作单元，即一次计算，通常用于计算 `RDD` 行动操作的结果。

![RDD 行动操作向 DAGScheduler 提交作业](../images/scheduler/action-job.png)

执行作业就相当于计算目标 RDD 的各个相关分区，该 RDD 就是执行行动操作的对象。一个作业中要计算的分区数（`numPartitions`）取决于该阶段是 [ResultStage](ResultStage.md) 还是 [ShuffleMapStage](ShuffleMapStage.md)。

作业从单个目标 RDD 开始，但最终可能包含其他 `RDD`，它们都是该 [RDD 血缘图](../rdd/lineage.md)的一部分。

父阶段总是 [ShuffleMapStage](ShuffleMapStage.md)。

![计算作业就是计算 RDD 的分区](../images/scheduler/rdd-job-partitions.png)

!!! note
    对于 [ResultStage](ResultStage.md)，并非总要计算所有分区，例如执行 `first()` 和 `lookup()` 这样的行动操作时。

## 创建实例 { #creating-instance }

创建 `ActiveJob` 需要以下参数：

* <span id="jobId"> 作业 ID
* [最终阶段](#finalStage)
* <span id="callSite"> `CallSite`
* <span id="listener"> [JobListener](JobListener.md)
* <span id="properties"> `Properties`

以下情况会创建 `ActiveJob`：

* 调用 `DAGScheduler` 的 [handleJobSubmitted](DAGScheduler.md#handleJobSubmitted) 或 [handleMapStageSubmitted](DAGScheduler.md#handleMapStageSubmitted) 时

## <span id="finalStage"> 最终阶段 { #final-stage }

[创建](#creating-instance) `ActiveJob` 时需要传入一个 [Stage](Stage.md)，它决定了作业的逻辑类型：

1. **Map 阶段作业**（用于 `submitMapStage`）：在提交任何下游阶段之前，为 [ShuffleMapStage](ShuffleMapStage.md) 计算 map 输出文件
1. **结果作业**：计算 [ResultStage](ResultStage.md)，以执行行动操作

## <Span id="finished"> 已完成（已计算）的分区 { #finished-computed-partitions }

`ActiveJob` 使用标志注册表 `finished` 跟踪各分区是否已经计算完成，已完成为 `true`，否则为 `false`。
