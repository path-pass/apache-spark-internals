# Stage { #stage }

`Stage` 是物理执行计划中[步骤](#implementations)的[抽象](#contract)。

!!! note
    **逻辑有向无环图（DAG）** 或 **逻辑执行计划** 就是 [RDD 血缘关系](../rdd/lineage.md)。

从这个意义上说，`Stage` 是一组并行任务，每个分区一个任务。这里的分区属于某个 RDD，该 RDD 计算 Spark 作业中所执行函数的部分结果。

![阶段、任务与提交作业](../images/scheduler/stage-tasks.png)

换句话说，Spark 作业就是被“切分”成多个阶段的计算。这里特意避用了 *分区* 这一保留术语。

## 契约 { #contract }

### <span id="findMissingPartitions"> 缺失的分区 { #missing-partitions }

```scala
findMissingPartitions(): Seq[Int]
```

缺失的分区，即 [RDD](#rdd) 中缺失且需要计算的分区的 ID

以下情况会使用：

* 请求 `DAGScheduler` [提交缺失的任务](DAGScheduler.md#submitMissingTasks)时

## 实现 { #implementations }

* [ResultStage](ResultStage.md)
* [ShuffleMapStage](ShuffleMapStage.md)

## 创建实例 { #creating-instance }

创建 `Stage` 需要以下参数：

* [阶段 ID](#id)
* [RDD](#rdd)
* <span id="numTasks"> 任务数
* <span id="parents"> 父 `Stage`
* <span id="firstJobId"> 第一个作业 ID
* <span id="callSite"> `CallSite`
* <span id="resourceProfileId"> 资源配置 ID

!!! note "抽象类"
    `Stage` 是抽象类，不能直接创建，只能通过[具体的 Stage](#implementations) 间接创建。

## <span id="rdd"> RDD { #rdd }

[创建](#creating-instance) `Stage` 时需要传入一个 [RDD](../rdd/RDD.md)。

## <span id="id"> 阶段 ID { #stage-id }

[创建](#creating-instance) `Stage` 时会为它指定一个唯一 ID。

!!! note
    `DAGScheduler` 使用内部计数器 [nextStageId](DAGScheduler.md#nextStageId) 跟踪[阶段提交](DAGScheduler.md#submitStage)的次数。

## <span id="makeNewStageAttempt"> 创建新的阶段尝试 { #making-new-stage-attempt }

```scala
makeNewStageAttempt(
  numPartitionsToCompute: Int,
  taskLocalityPreferences: Seq[Seq[TaskLocation]] = Seq.empty): Unit
```

`makeNewStageAttempt` 创建一个新的 [TaskMetrics](../executor/TaskMetrics.md)，并请求它向 [RDD](#rdd) 的 [SparkContext](../rdd/RDD.md#sparkContext) [注册自己](../executor/TaskMetrics.md#register)。

`makeNewStageAttempt` 根据当前 `Stage` 和 [nextAttemptId](#nextAttemptId) [创建一个 StageInfo](StageInfo.md#fromStage)，并把这个 `StageInfo` 保存到内部字段 [_latestInfo](#_latestInfo) 中。

最后，`makeNewStageAttempt` 递增内部计数器 [nextAttemptId](#nextAttemptId)。

!!! note
    `makeNewStageAttempt` 返回 `Unit`（即不返回任何结果），其作用是更新保存[最新 StageInfo](#_latestInfo) 的内部字段。

以下情况会使用 `makeNewStageAttempt`：

* 请求 `DAGScheduler` [提交阶段中缺失的任务](DAGScheduler.md#submitMissingTasks)时
