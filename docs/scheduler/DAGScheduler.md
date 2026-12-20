<style>
code {
  white-space : pre-wrap !important;
}
</style>

# DAGScheduler { #dagscheduler }

!!! note
    下面的介绍在很大程度上参考了 [org.apache.spark.scheduler.DAGScheduler](https://github.com/apache/spark/blob/master/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala) 的 scaladoc。由于 `DAGScheduler` 是一个 `private class`，它不会出现在官方 API 文档中。强烈建议你先阅读[源代码](https://github.com/apache/spark/blob/master/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala)，然后再阅读本页及相关页面。

## 简介 { #introduction }

`DAGScheduler` 是 Apache Spark 的调度层，使用[作业](ActiveJob.md)和[阶段](Stage.md)实现 **面向阶段的调度**。

`DAGScheduler` 把 **逻辑执行计划** 转换为 **物理执行计划**。逻辑执行计划是通过 [RDD 转换操作](../rdd/spark-rdd-transformations.md)构建的、由依赖组成的 [RDD 血缘关系](../rdd/lineage.md)；物理执行计划则由[阶段](Stage.md)组成。

![DAGScheduler 把 RDD 血缘关系转换为阶段 DAG](../images/scheduler/dagscheduler-rdd-lineage-stage-dag.png)

在 `RDD` 上调用[行动操作](../rdd/spark-rdd-actions.md)后，[SparkContext](../SparkContext.md) 把逻辑计划交给 `DAGScheduler`，后者再把它转换为一组阶段，并以 [TaskSet](TaskSet.md) 的形式提交执行。

![执行行动操作会在 DAGScheduler 中生成新的 ResultStage 和 ActiveJob](../images/scheduler/dagscheduler-rdd-partitions-job-resultstage.png)

`DAGScheduler` 只在 driver 上工作，并在 [SparkContext 初始化](../SparkContext.md)过程中创建，即在 [TaskScheduler](TaskScheduler.md) 和 [SchedulerBackend](SchedulerBackend.md) 就绪后立即创建。

![SparkContext 创建的 DAGScheduler 及其他服务](../images/scheduler/dagscheduler-new-instance.png)

`DAGScheduler` 在 Spark 中做三件事：

* 为作业计算 **执行 DAG**，即由阶段组成的 DAG
* 确定运行每个任务的[首选位置](#preferred-locations)
* 处理因 **shuffle 输出文件** 丢失而导致的失败

`DAGScheduler` 为每个作业计算由阶段组成的[有向无环图（DAG）](https://en.wikipedia.org/wiki/Directed_acyclic_graph)，跟踪哪些 RDD 和阶段输出已经物化，并找出运行作业的最小调度方案，然后把阶段提交给 [TaskScheduler](TaskScheduler.md)。

![DAGScheduler.submitJob](../images/scheduler/dagscheduler-submitjob.png)

除了生成执行 DAG，`DAGScheduler` 还会根据当前的缓存状态确定运行每个任务的首选位置，并把这些信息传给 [TaskScheduler](TaskScheduler.md)。

`DAGScheduler` 跟踪哪些 [RDD 已被缓存或持久化](../rdd/spark-rdd-caching.md)，以免“重新计算”它们，即重新执行 shuffle 的 map 端计算。`DAGScheduler` 记住哪些 [ShuffleMapStage](ShuffleMapStage.md) 已经生成了输出文件，这些文件保存在 [BlockManager](../storage/BlockManager.md) 中。

`DAGScheduler` 只关心缓存位置的坐标，即 RDD 每个分区所在的主机和 executor ID。

此外，`DAGScheduler` 还会处理因 shuffle 输出文件丢失而导致的失败，这时可能需要重新提交旧的阶段。阶段内不是由 shuffle 文件丢失引起的失败，由 `TaskScheduler` 自己处理：它会先对每个任务重试几次，仍不成功才取消整个阶段。

`DAGScheduler` 采用 **事件队列架构**：线程可以发布 `DAGSchedulerEvent` 事件，例如提交了新的作业或阶段，`DAGScheduler` 按顺序读取并执行这些事件。参见[事件总线](#event-loop)一节。

`DAGScheduler` 按拓扑顺序运行阶段。

`DAGScheduler` 使用 [SparkContext](../SparkContext.md)、[TaskScheduler](TaskScheduler.md)、[LiveListenerBus](LiveListenerBus.md)、[MapOutputTracker](MapOutputTracker.md) 和 [BlockManager](../storage/BlockManager.md) 提供的服务。不过，`DAGScheduler` 最少只需要一个 `SparkContext`，其他服务都可以从 `SparkContext` 获取。

当 `DAGScheduler` 因为[在 RDD 上执行行动操作](../rdd/index.md#actions)或[直接调用 SparkContext.runJob](../SparkContext.md#runJob) 而调度作业时，它会生成并行任务，为每个分区计算部分结果。

## 创建实例 { #creating-instance }

创建 `DAGScheduler` 需要以下参数：

* <span id="sc"> [SparkContext](../SparkContext.md)
* <span id="taskScheduler"> [TaskScheduler](TaskScheduler.md)
* <span id="listenerBus"> [LiveListenerBus](LiveListenerBus.md)
* <span id="mapOutputTracker"> [MapOutputTrackerMaster](MapOutputTrackerMaster.md)
* <span id="blockManagerMaster"> [BlockManagerMaster](../storage/BlockManagerMaster.md)
* <span id="env"> [SparkEnv](../SparkEnv.md)
* <span id="clock"> `Clock`

创建 [SparkContext](../SparkContext.md) 时会创建 `DAGScheduler`。

创建过程中，`DAGScheduler` 会请求 [TaskScheduler](#taskScheduler) [与 DAGScheduler 建立关联](TaskScheduler.md#setDAGScheduler)，并请求 [DAGScheduler 事件总线](#eventProcessLoop)开始接收事件。

## 提交 MapStage 以供执行（发布 MapStageSubmitted） { #submitMapStage }

```scala
submitMapStage[K, V, C](
  dependency: ShuffleDependency[K, V, C],
  callback: MapOutputStatistics => Unit,
  callSite: CallSite,
  properties: Properties): JobWaiter[MapOutputStatistics]
```

`submitMapStage` 从给定的 [ShuffleDependency](../rdd/ShuffleDependency.md) 获取 [RDD](../rdd/ShuffleDependency.md#rdd)。

`submitMapStage` 获取当前[作业 ID](#nextJobId)，然后把计数器加一，供后续提交使用。

`submitMapStage` 创建一个 [JobWaiter](JobWaiter.md)，用来等待 [MapOutputStatistics](MapOutputStatistics.md)。该 `JobWaiter` 等待 1 个任务，任务成功完成后，以计算出的 `MapOutputStatistics` 为参数调用给定的 `callback` 函数。

最后，`submitMapStage` 发布一个 [MapStageSubmitted](DAGSchedulerEvent.md#MapStageSubmitted)，并返回该 `JobWaiter`。

---

以下情况会使用：

* 请求 `SparkContext` [提交 MapStage 以供执行](../SparkContext.md#submitMapStage)时

## <span id="DAGSchedulerSource"> DAGSchedulerSource { #metricsSource }

`DAGScheduler` 使用 [DAGSchedulerSource](DAGSchedulerSource.md) 提供性能指标。

## <span id="event-loop"> DAGScheduler 事件总线 { #eventProcessLoop }

`DAGScheduler` 使用[事件总线](DAGSchedulerEventProcessLoop.md)在单独的线程上逐个异步处理调度事件。

`DAGScheduler` 在[创建](#creating-instance)时立即请求事件总线启动，并在调用其 [stop](#stop) 时停止事件总线。

`DAGScheduler` 定义了一组[事件发布方法](#event-posting-methods)，用于向事件总线发布 [DAGSchedulerEvent](DAGSchedulerEvent.md) 事件。

## TaskScheduler { #taskScheduler }

[创建](#creating-instance) `DAGScheduler` 时需要传入一个 [TaskScheduler](TaskScheduler.md)。

`TaskScheduler` 用于以下操作：

* [提交阶段中缺失的任务](#submitMissingTasks)
* [处理任务完成（CompletionEvent）](#handleTaskCompletion)
* [杀死任务](#killTaskAttempt)
* [让作业及所有仅供该作业使用的阶段失败](#failJobAndIndependentStages)
* [停止自身](#stop)

## 运行作业 { #runJob }

```scala
runJob[T, U](
  rdd: RDD[T],
  func: (TaskContext, Iterator[T]) => U,
  partitions: Seq[Int],
  callSite: CallSite,
  resultHandler: (Int, U) => Unit,
  properties: Properties): Unit
```

`runJob` [提交作业](#submitJob)，并一直等待到结果可用。

作业成功完成时，`runJob` 会记录如下 INFO 日志：

```text
Job [jobId] finished: [callSite], took [time] s
```

作业失败时，`runJob` 会记录如下 INFO 日志：

```text
Job [jobId] failed: [callSite], took [time] s
```

---

以下情况会使用 `runJob`：

* 请求 `SparkContext` [运行作业](../SparkContext.md#runJob)时

## 提交作业 { #submitJob }

```scala
submitJob[T, U](
  rdd: RDD[T],
  func: (TaskContext, Iterator[T]) => U,
  partitions: Seq[Int],
  callSite: CallSite,
  resultHandler: (Int, U) => Unit,
  properties: Properties): JobWaiter[U]
```

`submitJob` 递增内部计数器 [nextJobId](#nextJobId)。

`submitJob` 根据分区数和给定的 `resultHandler` 函数创建一个 [JobWaiter](JobWaiter.md)。

`submitJob` 请求 [DAGSchedulerEventProcessLoop](#eventProcessLoop) 发布一个 [JobSubmitted](DAGSchedulerEvent.md#JobSubmitted)。

最后，`submitJob` 返回该 `JobWaiter`。

如果分区列表为空，即没有要计算的分区，`submitJob` 会请求 [LiveListenerBus](#listenerBus) 发布 [SparkListenerJobStart](../SparkListenerEvent.md#SparkListenerJobStart) 和 [SparkListenerJobEnd](../SparkListenerEvent.md#SparkListenerJobEnd) 事件，后者带有 `JobSucceeded` 结果标记，然后返回一个无需等待任何任务的 [JobWaiter](JobWaiter.md)。

如果分区下标不在给定 `RDD` 的[分区](../rdd/RDD.md#partitions)范围内，`submitJob` 会抛出 `IllegalArgumentException`：

```text
Attempting to access a non-existent partition: [p]. Total number of partitions: [maxPartitions]
```

以下情况会使用 `submitJob`：

* 请求 `SparkContext` [提交作业](../SparkContext.md#submitJob)时
* 请求 `DAGScheduler` [运行作业](#runJob)时

## <span id="clearCacheLocs"> 分区放置偏好 { #cacheLocs }

`DAGScheduler` 按 RDD 和分区跟踪数据块的位置。

`DAGScheduler` 使用 [TaskLocation](TaskLocation.md)，其中包含主机名以及该主机上的 executor ID，具体类型为 `ExecutorCacheTaskLocation`。

键是 RDD 的 ID，值是按分区号索引的数组。

数组中的每个元素是对应 RDD 分区的缓存数据块位置集合，即这些数据块所在的 [BlockManager](../storage/BlockManager.md)。

[创建](#creating-instance) `DAGScheduler` 时初始化为空。

从 `DAGScheduler` 获取 [RDD 缓存数据块的位置](#getCacheLocs)时使用。

## ActiveJobs { #activeJobs }

`DAGScheduler` 跟踪 [ActiveJob](ActiveJob.md)：

* 请求它处理 [JobSubmitted](#handleJobSubmitted) 或 [MapStageSubmitted](#handleMapStageSubmitted) 事件时，添加新的 `ActiveJob`

* 请求它[在 ActiveJob 及独立阶段结束后进行清理](#cleanupStateForJobAndIndependentStages)时，移除该 `ActiveJob`。

* 调用其 [doCancelAllJobs](#doCancelAllJobs) 时，移除所有 `ActiveJobs`。

请求 `DAGScheduler` 处理 [JobGroupCancelled](#handleJobGroupCancelled) 或 [TaskCompletion](#handleTaskCompletion) 事件、执行 [cleanUpAfterSchedulerStop](#cleanUpAfterSchedulerStop) 以及[中止阶段](#abortStage)时，会使用 `ActiveJobs` 注册表。

ActiveJob 的数量可以通过性能指标 [job.activeJobs](DAGSchedulerSource.md#job.activeJobs) 获取。

## 为 RDD 创建 ResultStage { #createResultStage }

```scala
createResultStage(
  rdd: RDD[_],
  func: (TaskContext, Iterator[_]) => _,
  partitions: Array[Int],
  jobId: Int,
  callSite: CallSite): ResultStage
```

`createResultStage` 根据给定 [RDD](../rdd/RDD.md) 的 [ShuffleDependency 和 ResourceProfile](#getShuffleDependenciesAndResourceProfiles) 创建一个新的 [ResultStage](ResultStage.md)。

---

`createResultStage` [查找](#getShuffleDependenciesAndResourceProfiles)给定 [RDD](../rdd/RDD.md) 的 ShuffleDependency 和 ResourceProfile。

`createResultStage` [合并该阶段的 ResourceProfile](#mergeResourceProfilesForStage)，前提是已启用合并，否则报告异常。

`createResultStage` 执行以下检查，如果发现不符合要求的情况，可能会报告错误并中断执行：

* [checkBarrierStageWithDynamicAllocation](#checkBarrierStageWithDynamicAllocation)
* [checkBarrierStageWithNumSlots](#checkBarrierStageWithNumSlots)
* [checkBarrierStageWithRDDChainPattern](#checkBarrierStageWithRDDChainPattern)

`createResultStage` 调用 [getOrCreateParentStages](#getOrCreateParentStages)，传入这些 `ShuffleDependency` 和给定的 `jobId`。

`createResultStage` 使用计数器 [nextStageId](#nextStageId) 生成阶段 ID。

`createResultStage` 创建一个新的 [ResultStage](ResultStage.md)，传入的参数包括 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md) 的唯一 ID 等。

`createResultStage` 以阶段 ID 把该 `ResultStage` 注册到 [stageIdToStage](#stageIdToStage) 中。

`createResultStage` 执行 [updateJobIdStageIdMaps](#updateJobIdStageIdMaps)，并返回该 `ResultStage`。

---

以下情况会使用 `createResultStage`：

* 请求 `DAGScheduler` [处理 JobSubmitted 事件](#handleJobSubmitted)时

## 为 ShuffleDependency 创建 ShuffleMapStage { #createShuffleMapStage }

```scala
createShuffleMapStage(
  shuffleDep: ShuffleDependency[_, _, _],
  jobId: Int): ShuffleMapStage
```

`createShuffleMapStage` 按以下方式为给定的 [ShuffleDependency](../rdd/ShuffleDependency.md) 创建 [ShuffleMapStage](ShuffleMapStage.md)：

* 阶段 ID 基于内部计数器 [nextStageId](#nextStageId) 生成

* RDD 取自给定的 [ShuffleDependency](../rdd/ShuffleDependency.md#rdd)

* 任务数等于该 RDD 的[分区](../rdd/RDD.md#partitions)数

* [父 RDD](#getOrCreateParentStages)

* [MapOutputTrackerMaster](#mapOutputTracker)

`createShuffleMapStage` 把该 `ShuffleMapStage` 注册到内部注册表 [stageIdToStage](#stageIdToStage) 和 [shuffleIdToMapStage](#shuffleIdToMapStage) 中。

`createShuffleMapStage` 执行 [updateJobIdStageIdMaps](#updateJobIdStageIdMaps)。

`createShuffleMapStage` 请求 [MapOutputTrackerMaster](#mapOutputTracker) [检查其中是否包含该 shuffle ID](MapOutputTrackerMaster.md#containsShuffle)。

如果不包含，`createShuffleMapStage` 会记录如下 INFO 日志，并请求 [MapOutputTrackerMaster](#mapOutputTracker) [注册该 shuffle](MapOutputTrackerMaster.md#registerShuffle)。

```text
Registering RDD [id] ([creationSite]) as input to shuffle [shuffleId]
```

![DAGScheduler 询问 `MapOutputTrackerMaster` 是否已跟踪 shuffle map 输出](../images/scheduler/DAGScheduler-MapOutputTrackerMaster-containsShuffle.png)

以下情况会使用 `createShuffleMapStage`：

* 请求 `DAGScheduler` [为给定的 ShuffleDependency 查找或创建 ShuffleMapStage](#getOrCreateShuffleMapStage) 时

## 作业及独立阶段结束后的清理 { #cleanupStateForJobAndIndependentStages }

```scala
cleanupStateForJobAndIndependentStages(
  job: ActiveJob): Unit
```

`cleanupStateForJobAndIndependentStages` 清理 `job` 以及所有 *不* 属于其他作业的阶段的状态。

`cleanupStateForJobAndIndependentStages` 在内部注册表 [jobIdToStageIds](#jobIdToStageIds) 中查找 `job`。

如果找不到任何阶段，会记录如下 ERROR 日志：

```text
No stages registered for job [jobId]
```

否则，`cleanupStateForJobAndIndependentStages` 使用注册表 [stageIdToStage](#stageIdToStage) 查找这些阶段，得到的是真正的阶段对象，而不是 ID！

对每个阶段，`cleanupStateForJobAndIndependentStages` 读取该阶段所属的作业。

如果 `job` 不在该阶段所属的作业中，会记录如下 ERROR 日志：

```text
Job [jobId] not registered for stage [stageId] even though that stage was registered for the job
```

如果该阶段只属于 `job`，就从 [runningStages](#runningStages)、[shuffleIdToMapStage](#shuffleIdToMapStage)、[waitingStages](#waitingStages)、[failedStages](#failedStages) 和 [stageIdToStage](#stageIdToStage) 这些注册表中清理该阶段及其 ID。

从 [runningStages](#runningStages) 中移除时，日志中会出现以下 DEBUG 消息：

```text
Removing running stage [stageId]
```

从 [waitingStages](#waitingStages) 中移除时，日志中会出现以下 DEBUG 消息：

```text
Removing stage [stageId] from waiting set.
```

从 [failedStages](#failedStages) 中移除时，日志中会出现以下 DEBUG 消息：

```text
Removing stage [stageId] from failed set.
```

以 [stageIdToStage](#stageIdToStage) 作为源注册表完成所有清理后，如果该阶段只属于这一个 `job`，日志中会出现以下 DEBUG 消息：

```text
After removal of stage [stageId], remaining stages = [stageIdToStage.size]
```

随后，从 [jobIdToStageIds](#jobIdToStageIds)、[jobIdToActiveJob](#jobIdToActiveJob) 和 [activeJobs](#activeJobs) 注册表中移除 `job`。

同时移除 `job` 的最终阶段，即 [ResultStage](ResultStage.md#removeActiveJob) 或 [ShuffleMapStage](ShuffleMapStage.md#removeActiveJob)。

[`ResultTask` 成功完成时的 handleTaskCompletion](DAGSchedulerEventProcessLoop.md#handleTaskCompletion-Success-ResultTask)、[failJobAndIndependentStages](#failJobAndIndependentStages) 和 [markMapStageJobAsFinished](#markMapStageJobAsFinished) 中会使用 `cleanupStateForJobAndIndependentStages`。

## 把 ShuffleMapStage 作业标记为已完成 { #markMapStageJobAsFinished }

```scala
markMapStageJobAsFinished(
  job: ActiveJob,
  stats: MapOutputStatistics): Unit
```

`markMapStageJobAsFinished` 把给定的 [ActiveJob](ActiveJob.md) 标记为已完成，并发布一个 [SparkListenerJobEnd](../SparkListenerEvent.md#SparkListenerJobEnd)。

---

`markMapStageJobAsFinished` 请求给定的 [ActiveJob](ActiveJob.md) 把[已完成分区](ActiveJob.md#finished)注册表中的第 0 位设为 `true`，并[增加已完成任务的数量](ActiveJob.md#numFinished)。

`markMapStageJobAsFinished` 从给定的 `ActiveJob` 获取 [JobListener](ActiveJob.md#listener)，并调用其 [taskSucceeded](JobListener.md#taskSucceeded)，传入下标 0 和给定的 [MapOutputStatistics](MapOutputStatistics.md)。

`markMapStageJobAsFinished` 执行 [cleanupStateForJobAndIndependentStages](#cleanupStateForJobAndIndependentStages)。

最后，`markMapStageJobAsFinished` 请求 [LiveListenerBus](#listenerBus) [发布](LiveListenerBus.md#post)一个 [SparkListenerJobEnd](../SparkListenerEvent.md#SparkListenerJobEnd)。

以下情况会使用 `markMapStageJobAsFinished`：

* 调用 `DAGScheduler` 的 [handleMapStageSubmitted](#handleMapStageSubmitted) 或 [markMapStageJobsAsFinished](#markMapStageJobsAsFinished) 时

## 查找或创建 RDD 缺失的直接父 ShuffleMapStage（针对 ShuffleDependency） { #getOrCreateParentStages }

```scala
getOrCreateParentStages(
  rdd: RDD[_],
  firstJobId: Int): List[Stage]
```

`getOrCreateParentStages` [查找输入 `rdd` 的所有直接父 ShuffleDependency](#getShuffleDependencies)，然后为每个 [ShuffleDependency](../rdd/ShuffleDependency.md) [查找 ShuffleMapStage](#getOrCreateShuffleMapStage)。

请求 `DAGScheduler` 创建 [ShuffleMapStage](#createShuffleMapStage) 或 [ResultStage](#createResultStage) 时，会使用 `getOrCreateParentStages`。

## 把阶段标记为已完成 { #markStageAsFinished }

```scala
markStageAsFinished(
  stage: Stage,
  errorMessage: Option[String] = None,
  willRetry: Boolean = false): Unit
```

`markStageAsFinished`……FIXME

以下情况会使用 `markStageAsFinished`：……FIXME

## 查找 ShuffleDependency 对应的 ShuffleMapStage { #getOrCreateShuffleMapStage }

```scala
getOrCreateShuffleMapStage(
  shuffleDep: ShuffleDependency[_, _, _],
  firstJobId: Int): ShuffleMapStage
```

`getOrCreateShuffleMapStage` 按给定 [ShuffleDependency](../rdd/ShuffleDependency.md) 的 [shuffleId](../rdd/ShuffleDependency.md#shuffleId) 在内部注册表 [shuffleIdToMapStage](#shuffleIdToMapStage) 中查找 [ShuffleMapStage](ShuffleMapStage.md)，找到就返回。

如果找不到，`getOrCreateShuffleMapStage` 会[查找所有缺失的祖先 shuffle 依赖](#getMissingAncestorShuffleDependencies)，并[创建缺失的 ShuffleMapStage](#createShuffleMapStage)，包括输入 `ShuffleDependency` 对应的那一个。

以下情况会使用 `getOrCreateShuffleMapStage`：

* 请求 `DAGScheduler` [查找或创建 RDD 缺失的直接父 ShuffleMapStage](#getOrCreateParentStages)、[查找阶段缺失的父 ShuffleMapStage](#getMissingParentStages)、[处理 MapStageSubmitted 事件](#handleMapStageSubmitted)以及[检查阶段对另一个阶段的依赖](#stageDependsOn)时

### RDD 缺失的 ShuffleDependency { #getMissingAncestorShuffleDependencies }

```scala
getMissingAncestorShuffleDependencies(
   rdd: RDD[_]): Stack[ShuffleDependency[_, _, _]]
```

`getMissingAncestorShuffleDependencies` 遍历给定 [RDD](../rdd/index.md) 的 [RDD 血缘关系](../rdd/lineage.md)，找出所有缺失的 [ShuffleDependency](../rdd/ShuffleDependency.md)。

!!! note
    `RDD` 的某个 [ShuffleDependency](../rdd/ShuffleDependency.md) 如果没有注册到内部注册表 [shuffleIdToMapStage](#shuffleIdToMapStage) 中，就被视为缺失。

在内部，`getMissingAncestorShuffleDependencies` [查找输入 `RDD` 的直接父 shuffle 依赖](#getShuffleDependencies)，收集其中尚未在内部注册表 [shuffleIdToMapStage](#shuffleIdToMapStage) 中注册的 shuffle 依赖，并对这些父 shuffle 依赖的 `RDD` 重复这一过程。

## 查找 RDD 的直接父 shuffle 依赖 { #getShuffleDependencies }

```scala
getShuffleDependencies(
   rdd: RDD[_]): HashSet[ShuffleDependency[_, _, _]]
```

`getShuffleDependencies` 查找给定 [RDD](../rdd/index.md) 的直接父 [shuffle 依赖](../rdd/ShuffleDependency.md)。

![getShuffleDependencies 查找直接父 ShuffleDependency（shuffle1 和 shuffle2）](../images/scheduler/spark-DAGScheduler-getShuffleDependencies.png)

在内部，`getShuffleDependencies` 取输入 RDD 的直接 rdd/index.md#dependencies[shuffle 依赖]，以及沿 [RDD 血缘关系](../rdd/lineage.md)中所有非 ``ShuffleDependencies`` 的父依赖向上查找到的直接 shuffle 依赖。

请求 `DAGScheduler` 针对 RDD 的 ShuffleDependency [查找或创建缺失的直接父 ShuffleMapStage](#getOrCreateParentStages)，以及[查找给定 RDD 所有缺失的 shuffle 依赖](#getMissingAncestorShuffleDependencies)时，会使用 `getShuffleDependencies`。

## 让作业及其独占的阶段失败 { #failJobAndIndependentStages }

```scala
failJobAndIndependentStages(
  job: ActiveJob,
  failureReason: String,
  exception: Option[Throwable] = None): Unit
```

`failJobAndIndependentStages` 让输入的 `job` 以及仅供该作业使用的所有阶段失败。

在内部，`failJobAndIndependentStages` 使用[内部注册表 `jobIdToStageIds`](#jobIdToStageIds) 查找为该作业注册的阶段。

如果找不到任何阶段，日志中会出现以下 ERROR 消息：

```
No stages registered for job [id]
```

否则，对每个阶段，`failJobAndIndependentStages` 查找该阶段所属作业的 ID。

如果找不到任何阶段，或者这些阶段没有引用该作业，日志中会出现以下 ERROR 消息：

```
Job [id] not registered for stage [id] even though that stage was registered for the job
```

只有当该阶段仅关联一个已注册的作业，并且处于 RUNNING 状态，即在内部注册表 `runningStages` 中时，才会 TaskScheduler.md#contract[请求 `TaskScheduler` 取消该阶段的任务]，并[把该阶段标记为已完成](#markStageAsFinished)。

NOTE: `failJobAndIndependentStages` 使用内部注册表 [jobIdToStageIds](#jobIdToStageIds)、[stageIdToStage](#stageIdToStage) 和 [runningStages](#runningStages)。

以下情况会使用 `failJobAndIndependentStages`：……FIXME

## 中止阶段 { #abortStage }

```scala
abortStage(
  failedStage: Stage,
  reason: String,
  exception: Option[Throwable]): Unit
```

`abortStage` 是一个内部方法，找出依赖 `failedStage` 阶段的所有活跃作业，并让它们失败。

`abortStage` 在内部注册表 [stageIdToStage](#stageIdToStage) 中查找 `failedStage` 阶段，如果该阶段之前没有注册过就退出。

如果注册过，`abortStage` 会在内部注册表 [activeJobs](#activeJobs) 中找出所有[最终阶段依赖 `failedStage` 阶段](#stageDependsOn)的活跃作业。

此时，`abortStage` 把失败阶段的 [StageInfo](StageInfo.md) 中的 `completionTime` 属性设为当前时间，单位为毫秒。

随后，`abortStage` 把上述依赖该失败阶段的所有活跃作业，以及不属于其他作业的阶段，即 *独立阶段*，[标记为失败](#failJobAndIndependentStages)，失败原因为 "Job aborted due to stage failure: [reason]"，并附带输入的 `exception`。

如果没有作业依赖该失败阶段，日志中会出现以下 INFO 消息：

```text
Ignoring failure of [failedStage] because all jobs depending on it are done
```

请求 `DAGScheduler` [处理 TaskSetFailed 事件](#handleTaskSetFailed)、[提交阶段](#submitStage)、[提交阶段中缺失的任务](#submitMissingTasks)以及[处理 TaskCompletion 事件](#handleTaskCompletion)时，会使用 `abortStage`。

## 检查阶段是否依赖给定阶段 { #stageDependsOn }

```scala
stageDependsOn(
  stage: Stage,
  target: Stage): Boolean
```

`stageDependsOn` 比较两个阶段：如果 `stage` 依赖 `target` 阶段就返回 `true`，否则返回 `false`。

NOTE: 如果 `B` 是 `A` 的祖先之一，则阶段 `A` 依赖阶段 `B`。

在内部，`stageDependsOn` 遍历输入 `stage` 的 RDD 图。对于通过 `RDD.dependencies` 获取的每个依赖，`stageDependsOn` 按依赖类型分别处理。如果是 [NarrowDependency](../rdd/NarrowDependency.md)，就把该依赖对应的 RDD 压入待访问的 RDD 栈。如果是 [ShuffleDependency](../rdd/ShuffleDependency.md)，就根据该依赖和 ``stage`` 的第一个作业 ID [查找 `ShuffleDependency` 对应的 `ShuffleMapStage`](#getOrCreateShuffleMapStage)；如果该 map 阶段已就绪，即所有分区都有 shuffle 输出，就把该阶段对应的 RDD 压入待访问的 RDD 栈。

访问完输入 `stage` 的所有 RDD 后，`stageDependsOn` 检查 ``target`` 的 RDD 是否在 `stage` 的 RDD 之中，即 `stage` 是否依赖 `target` 阶段。

请求 `DAGScheduler` [中止阶段](#abortStage)时会使用 `stageDependsOn`。

## Submitting Waiting Child Stages for Execution { #submitWaitingChildStages }

```scala
submitWaitingChildStages(
  parent: Stage): Unit
```

`submitWaitingChildStages` submits for execution all waiting stages for which the input `parent` Stage.md[Stage] is the direct parent.

NOTE: *Waiting stages* are the stages registered in [`waitingStages` internal registry](#waitingStages).

When executed, you should see the following `TRACE` messages in the logs:

```text
Checking if any dependencies of [parent] are now runnable
running: [runningStages]
waiting: [waitingStages]
failed: [failedStages]
```

`submitWaitingChildStages` finds child stages of the input `parent` stage, removes them from `waitingStages` internal registry, and [submits](#submitStage) one by one sorted by their job ids.

`submitWaitingChildStages` is used when `DAGScheduler` is requested to [submits missing tasks for a stage](#submitMissingTasks) and [handles a successful ShuffleMapTask completion](#handleTaskCompletion).

## Submitting Stage (with Missing Parents) for Execution { #submitStage }

```scala
submitStage(
  stage: Stage): Unit
```

`submitStage` submits the input `stage` or its missing parents (if there any stages not computed yet before the input `stage` could).

NOTE: `submitStage` is also used to DAGSchedulerEventProcessLoop.md#resubmitFailedStages[resubmit failed stages].

`submitStage` recursively submits any missing parents of the `stage`.

Internally, `submitStage` first finds the earliest-created job id that needs the `stage`.

NOTE: A stage itself tracks the jobs (their ids) it belongs to (using the internal `jobIds` registry).

The following steps depend on whether there is a job or not.

If there are no jobs that require the `stage`, `submitStage` [aborts it](#abortStage) with the reason:

```text
No active job for stage [id]
```

If however there is a job for the `stage`, you should see the following DEBUG message in the logs:

```text
submitStage([stage])
```

`submitStage` checks the status of the `stage` and continues when it was not recorded in [waiting](#waitingStages), [running](#runningStages) or [failed](#failedStages) internal registries. It simply exits otherwise.

With the `stage` ready for submission, `submitStage` calculates the [list of missing parent stages of the `stage`](#getMissingParentStages) (sorted by their job ids). You should see the following DEBUG message in the logs:

```text
missing: [missing]
```

When the `stage` has no parent stages missing, you should see the following INFO message in the logs:

```
Submitting [stage] ([stage.rdd]), which has no missing parents
```

`submitStage` [submits the `stage`](#submitMissingTasks) (with the earliest-created job id) and finishes.

If however there are missing parent stages for the `stage`, `submitStage` [submits all the parent stages](#submitStage), and the `stage` is recorded in the internal [waitingStages](#waitingStages) registry.

`submitStage` is used recursively for missing parents of the given stage and when DAGScheduler is requested for the following:

* [resubmitFailedStages](#resubmitFailedStages) (ResubmitFailedStages event)

* [submitWaitingChildStages](#submitWaitingChildStages) (CompletionEvent event)

* Handle [JobSubmitted](#handleJobSubmitted), [MapStageSubmitted](#handleMapStageSubmitted) and [TaskCompletion](#handleTaskCompletion) events

## Stage Attempts { #stage-attempts }

A single stage can be re-executed in multiple *attempts* due to fault recovery. The number of attempts is configured (FIXME).

If `TaskScheduler` reports that a task failed because a map output file from a previous stage was lost, the DAGScheduler resubmits the lost stage. This is detected through a DAGSchedulerEventProcessLoop.md#handleTaskCompletion-FetchFailed[`CompletionEvent` with `FetchFailed`], or an [ExecutorLost](#ExecutorLost) event. DAGScheduler will wait a small amount of time to see whether other nodes or tasks fail, then resubmit `TaskSets` for any lost stage(s) that compute the missing tasks.

Please note that tasks from the old attempts of a stage could still be running.

A stage object tracks multiple [StageInfo](StageInfo.md) objects to pass to Spark listeners or the web UI.

The latest `StageInfo` for the most recent attempt for a stage is accessible through `latestInfo`.

## Preferred Locations { #preferred-locations }

DAGScheduler computes where to run each task in a stage based on the rdd/index.md#getPreferredLocations[preferred locations of its underlying RDDs], or [the location of cached or shuffle data](#getCacheLocs).

## Adaptive Query Planning / Adaptive Scheduling { #adaptive-query-planning }

See [SPARK-9850 Adaptive execution in Spark](https://issues.apache.org/jira/browse/SPARK-9850) for the design document. The work is currently in progress.

[DAGScheduler.submitMapStage](https://github.com/apache/spark/blob/master/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala#L661) method is used for adaptive query planning, to run map stages and look at statistics about their outputs before submitting downstream stages.

## ScheduledExecutorService daemon services { #scheduledexecutorservice-daemon-services }

DAGScheduler uses the following ScheduledThreadPoolExecutors (with the policy of removing cancelled tasks from a work queue at time of cancellation):

* `dag-scheduler-message` - a daemon thread pool using `j.u.c.ScheduledThreadPoolExecutor` with core pool size `1`. It is used to post a DAGSchedulerEventProcessLoop.md#ResubmitFailedStages[ResubmitFailedStages] event when DAGSchedulerEventProcessLoop.md#handleTaskCompletion-FetchFailed[`FetchFailed` is reported].

They are created using `ThreadUtils.newDaemonSingleThreadScheduledExecutor` method that uses Guava DSL to instantiate a ThreadFactory.

## Finding Missing Parent ShuffleMapStages For Stage { #getMissingParentStages }

```scala
getMissingParentStages(
  stage: Stage): List[Stage]
```

`getMissingParentStages` finds missing parent [ShuffleMapStage](ShuffleMapStage.md)s in the dependency graph of the input `stage` (using the [breadth-first search algorithm](https://en.wikipedia.org/wiki/Breadth-first_search)).

Internally, `getMissingParentStages` starts with the ``stage``'s RDD and walks up the tree of all parent RDDs to find [uncached partitions](#getCacheLocs).

NOTE: A `Stage` tracks the associated RDD using Stage.md#rdd[`rdd` property].

NOTE: An _uncached partition_ of a RDD is a partition that has `Nil` in the [internal registry of partition locations per RDD](#cacheLocs) (which results in no RDD blocks in any of the active storage:BlockManager.md[BlockManager]s on executors).

`getMissingParentStages` traverses the rdd/index.md#dependencies[parent dependencies of the RDD] and acts according to their type, i.e. [ShuffleDependency](../rdd/ShuffleDependency.md) or [NarrowDependency](../rdd/NarrowDependency.md).

NOTE: [ShuffleDependency](../rdd/ShuffleDependency.md) and [NarrowDependency](../rdd/NarrowDependency.md) are the main top-level [Dependencies](../rdd/Dependency.md).

For each `NarrowDependency`, `getMissingParentStages` simply marks the corresponding RDD to visit and moves on to a next dependency of a RDD or works on another unvisited parent RDD.

NOTE: [NarrowDependency](../rdd/NarrowDependency.md) is a RDD dependency that allows for pipelined execution.

`getMissingParentStages` focuses on `ShuffleDependency` dependencies.

NOTE: [ShuffleDependency](../rdd/ShuffleDependency.md) is a RDD dependency that represents a dependency on the output of a [ShuffleMapStage](ShuffleMapStage.md), i.e. **shuffle map stage**.

For each `ShuffleDependency`, `getMissingParentStages` [finds `ShuffleMapStage` stages](#getOrCreateShuffleMapStage). If the `ShuffleMapStage` is not _available_, it is added to the set of missing (map) stages.

NOTE: A `ShuffleMapStage` is *available* when all its partitions are computed, i.e. results are available (as blocks).

CAUTION: FIXME...IMAGE with ShuffleDependencies queried

`getMissingParentStages` is used when `DAGScheduler` is requested to [submit a stage](#submitStage) and handle [JobSubmitted](#handleJobSubmitted) and [MapStageSubmitted](#handleMapStageSubmitted) events.

## Submitting Missing Tasks of Stage { #submitMissingTasks }

```scala
submitMissingTasks(
  stage: Stage,
  jobId: Int): Unit
```

`submitMissingTasks` prints out the following DEBUG message to the logs:

```text
submitMissingTasks([stage])
```

`submitMissingTasks` requests the given [Stage](Stage.md) for the [missing partitions](Stage.md#findMissingPartitions) (partitions that need to be computed).

`submitMissingTasks` adds the stage to the [runningStages](#runningStages) internal registry.

`submitMissingTasks` notifies the [OutputCommitCoordinator](#outputCommitCoordinator) that [stage execution started](../OutputCommitCoordinator.md#stageStart).

<span id="submitMissingTasks-taskIdToLocations">
`submitMissingTasks` [determines preferred locations](#getPreferredLocs) (_task locality preferences_) of the missing partitions.

`submitMissingTasks` requests the stage for a [new stage attempt](Stage.md#makeNewStageAttempt).

`submitMissingTasks` requests the [LiveListenerBus](#listenerBus) to [post](LiveListenerBus.md#post) a [SparkListenerStageSubmitted](../SparkListener.md#SparkListenerStageSubmitted) event.

`submitMissingTasks` uses the [closure Serializer](#closureSerializer) to [serialize](serializer:Serializer.md#serialize) the stage and create a so-called task binary. `submitMissingTasks` serializes the RDD (of the stage) and either the `ShuffleDependency` or the compute function based on the type of the stage (`ShuffleMapStage` or `ResultStage`, respectively).

`submitMissingTasks` creates a [broadcast variable](../SparkContext.md#broadcast) for the task binary.

!!! note
    That shows how important [broadcast variable](../broadcast-variables/index.md)s are for Spark itself to distribute data among executors in a Spark application in the most efficient way.

`submitMissingTasks` creates [tasks](Task.md) for every missing partition:

* [ShuffleMapTasks](ShuffleMapTask.md) for a [ShuffleMapStage](ShuffleMapStage.md)

* [ResultTasks](ResultTask.md) for a [ResultStage](ResultStage.md)

If there are tasks to submit for execution (i.e. there are missing partitions in the stage), submitMissingTasks prints out the following INFO message to the logs:

```text
Submitting [size] missing tasks from [stage] ([rdd]) (first 15 tasks are for partitions [partitionIds])
```

`submitMissingTasks` requests the [TaskScheduler](#taskScheduler) to TaskScheduler.md#submitTasks[submit the tasks for execution] (as a new TaskSet.md[TaskSet]).

With no tasks to submit for execution, `submitMissingTasks` [marks the stage as finished successfully](#markStageAsFinished).

`submitMissingTasks` prints out the following DEBUG messages based on the type of the stage:

```text
Stage [stage] is actually done; (available: [isAvailable],available outputs: [numAvailableOutputs],partitions: [numPartitions])
```

or

```text
Stage [stage] is actually done; (partitions: [numPartitions])
```

for `ShuffleMapStage` and `ResultStage`, respectively.

In the end, with no tasks to submit for execution, `submitMissingTasks` [submits waiting child stages for execution](#submitWaitingChildStages) and exits.

`submitMissingTasks` is used when `DAGScheduler` is requested to [submit a stage for execution](#submitStage).

## Finding Preferred Locations for Missing Partitions { #getPreferredLocs }

```scala
getPreferredLocs(
  rdd: RDD[_],
  partition: Int): Seq[TaskLocation]
```

`getPreferredLocs` is simply an alias for the internal (recursive) [getPreferredLocsInternal](#getPreferredLocsInternal).

---

`getPreferredLocs` is used when:

* `SparkContext` is requested to [getPreferredLocs](../SparkContext.md#getPreferredLocs)
* `DAGScheduler` is requested to [submit the missing tasks of a stage](#submitMissingTasks)

## Finding BlockManagers (Executors) for Cached RDD Partitions (aka Block Location Discovery) { #getCacheLocs }

```scala
getCacheLocs(
   rdd: RDD[_]): IndexedSeq[Seq[TaskLocation]]
```

`getCacheLocs` gives [TaskLocations](TaskLocation.md) (block locations) for the partitions of the input `rdd`. `getCacheLocs` caches lookup results in [cacheLocs](#cacheLocs) internal registry.

NOTE: The size of the collection from `getCacheLocs` is exactly the number of partitions in `rdd` RDD.

NOTE: The size of every [TaskLocation](TaskLocation.md) collection (i.e. every entry in the result of `getCacheLocs`) is exactly the number of blocks managed using storage:BlockManager.md[BlockManagers] on executors.

Internally, `getCacheLocs` finds `rdd` in the [cacheLocs](#cacheLocs) internal registry (of partition locations per RDD).

If `rdd` is not in [cacheLocs](#cacheLocs) internal registry, `getCacheLocs` branches per its storage:StorageLevel.md[storage level].

For `NONE` storage level (i.e. no caching), the result is an empty locations (i.e. no location preference).

For other non-``NONE`` storage levels, `getCacheLocs` storage:BlockManagerMaster.md#getLocations-block-array[requests `BlockManagerMaster` for block locations] that are then mapped to [TaskLocations](TaskLocation.md) with the hostname of the owning `BlockManager` for a block (of a partition) and the executor id.

`getCacheLocs` records the computed block locations per partition (as [TaskLocation](TaskLocation.md)) in [cacheLocs](#cacheLocs) internal registry.

NOTE: `getCacheLocs` requests locations from `BlockManagerMaster` using storage:BlockId.md#RDDBlockId[RDDBlockId] with the RDD id and the partition indices (which implies that the order of the partitions matters to request proper blocks).

NOTE: DAGScheduler uses TaskLocation.md[TaskLocations] (with host and executor) while storage:BlockManagerMaster.md[BlockManagerMaster] uses storage:BlockManagerId.md[] (to track similar information, i.e. block locations).

`getCacheLocs` is used when `DAGScheduler` is requested to find [missing parent MapStages](#getMissingParentStages) and [getPreferredLocsInternal](#getPreferredLocsInternal).

## Finding Placement Preferences for RDD Partition (recursively) { #getPreferredLocsInternal }

```scala
getPreferredLocsInternal(
   rdd: RDD[_],
  partition: Int,
  visited: HashSet[(RDD[_], Int)]): Seq[TaskLocation]
```

`getPreferredLocsInternal` first [finds the `TaskLocations` for the `partition` of the `rdd`](#getCacheLocs) (using [cacheLocs](#cacheLocs) internal cache) and returns them.

Otherwise, if not found, `getPreferredLocsInternal` rdd/index.md#preferredLocations[requests `rdd` for the preferred locations of `partition`] and returns them.

NOTE: Preferred locations of the partitions of a RDD are also called *placement preferences* or *locality preferences*.

Otherwise, if not found, `getPreferredLocsInternal` finds the first parent [NarrowDependency](../rdd/NarrowDependency.md) and (recursively) [finds `TaskLocations`](#getPreferredLocsInternal).

If all the attempts fail to yield any non-empty result, `getPreferredLocsInternal` returns an empty collection of TaskLocation.md[TaskLocations].

`getPreferredLocsInternal` is used when `DAGScheduler` is requested for the [preferred locations for missing partitions](#getPreferredLocs).

## Stopping DAGScheduler { #stop }

```scala
stop(): Unit
```

`stop` stops the internal `dag-scheduler-message` thread pool, [dag-scheduler-event-loop](#event-loop), and [TaskScheduler](TaskScheduler.md#stop).

`stop` is used when `SparkContext` is requested to [stop](../SparkContext.md#stop).

## Killing Task { #killTaskAttempt }

```scala
killTaskAttempt(
  taskId: Long,
  interruptThread: Boolean,
  reason: String): Boolean
```

`killTaskAttempt` requests the [TaskScheduler](#taskScheduler) to [kill a task](TaskScheduler.md#killTaskAttempt).

`killTaskAttempt` is used when `SparkContext` is requested to [kill a task](../SparkContext.md#killTaskAttempt).

## cleanUpAfterSchedulerStop { #cleanUpAfterSchedulerStop }

```scala
cleanUpAfterSchedulerStop(): Unit
```

`cleanUpAfterSchedulerStop`...FIXME

`cleanUpAfterSchedulerStop` is used when `DAGSchedulerEventProcessLoop` is requested to [onStop](DAGSchedulerEventProcessLoop.md#onStop).

## removeExecutorAndUnregisterOutputs { #removeExecutorAndUnregisterOutputs }

```scala
removeExecutorAndUnregisterOutputs(
  execId: String,
  fileLost: Boolean,
  hostToUnregisterOutputs: Option[String],
  maybeEpoch: Option[Long] = None): Unit
```

removeExecutorAndUnregisterOutputs...FIXME

removeExecutorAndUnregisterOutputs is used when DAGScheduler is requested to handle [task completion](#handleTaskCompletion) (due to a fetch failure) and [executor lost](#handleExecutorLost) events.

## markMapStageJobsAsFinished { #markMapStageJobsAsFinished }

```scala
markMapStageJobsAsFinished(
  shuffleStage: ShuffleMapStage): Unit
```

`markMapStageJobsAsFinished` checks out whether the given [ShuffleMapStage](ShuffleMapStage.md) is [fully-available](ShuffleMapStage.md#isAvailable) yet there are still [map-stage jobs](ShuffleMapStage.md#mapStageJobs) running.

If so, `markMapStageJobsAsFinished` requests the [MapOutputTrackerMaster](#mapOutputTracker) for the [statistics](MapOutputTrackerMaster.md#getStatistics) (for the [ShuffleDependency](ShuffleMapStage.md#shuffleDep) of the given [ShuffleMapStage](ShuffleMapStage.md)).

For every map-stage job, `markMapStageJobsAsFinished` [marks the map-stage job as finished](#markMapStageJobAsFinished) (with the statistics).

`markMapStageJobsAsFinished` is used when:

* `DAGScheduler` is requested to [submit missing tasks](#submitMissingTasks) (of a `ShuffleMapStage` that has just been computed) and [processShuffleMapStageCompletion](#processShuffleMapStageCompletion)

## processShuffleMapStageCompletion { #processShuffleMapStageCompletion }

```scala
processShuffleMapStageCompletion(
  shuffleStage: ShuffleMapStage): Unit
```

`processShuffleMapStageCompletion`...FIXME

`processShuffleMapStageCompletion` is used when:

* `DAGScheduler` is requested to [handleTaskCompletion](#handleTaskCompletion) and [handleShuffleMergeFinalized](#handleShuffleMergeFinalized)

## handleShuffleMergeFinalized { #handleShuffleMergeFinalized }

```scala
handleShuffleMergeFinalized(
  stage: ShuffleMapStage): Unit
```

`handleShuffleMergeFinalized`...FIXME

`handleShuffleMergeFinalized` is used when:

* `DAGSchedulerEventProcessLoop` is requested to [handle a ShuffleMergeFinalized event](DAGSchedulerEventProcessLoop.md#ShuffleMergeFinalized)

## scheduleShuffleMergeFinalize { #scheduleShuffleMergeFinalize }

```scala
scheduleShuffleMergeFinalize(
  stage: ShuffleMapStage): Unit
```

`scheduleShuffleMergeFinalize`...FIXME

`scheduleShuffleMergeFinalize` is used when:

* `DAGScheduler` is requested to [handle a task completion](#handleTaskCompletion)

### finalizeShuffleMerge { #finalizeShuffleMerge }

```scala
finalizeShuffleMerge(
  stage: ShuffleMapStage): Unit
```

`finalizeShuffleMerge`...FIXME

## updateJobIdStageIdMaps { #updateJobIdStageIdMaps }

```scala
updateJobIdStageIdMaps(
  jobId: Int,
  stage: Stage): Unit
```

`updateJobIdStageIdMaps`...FIXME

`updateJobIdStageIdMaps` is used when `DAGScheduler` is requested to create [ShuffleMapStage](#createShuffleMapStage) and [ResultStage](#createResultStage) stages.

## executorHeartbeatReceived { #executorHeartbeatReceived }

```scala
executorHeartbeatReceived(
  execId: String,
  // (taskId, stageId, stageAttemptId, accumUpdates)
  accumUpdates: Array[(Long, Int, Int, Seq[AccumulableInfo])],
  blockManagerId: BlockManagerId,
  // (stageId, stageAttemptId) -> metrics
  executorUpdates: mutable.Map[(Int, Int), ExecutorMetrics]): Boolean
```

`executorHeartbeatReceived` posts a [SparkListenerExecutorMetricsUpdate](../SparkListener.md#SparkListenerExecutorMetricsUpdate) (to [listenerBus](#listenerBus)) and informs [BlockManagerMaster](../storage/BlockManagerMaster.md) that `blockManagerId` block manager is alive (by posting [BlockManagerHeartbeat](../storage/BlockManagerMaster.md#BlockManagerHeartbeat)).

`executorHeartbeatReceived` is used when `TaskSchedulerImpl` is requested to [handle an executor heartbeat](TaskSchedulerImpl.md#executorHeartbeatReceived).

## Event Handlers { #event-handlers }

### AllJobsCancelled Event Handler { #doCancelAllJobs }

```scala
doCancelAllJobs(): Unit
```

`doCancelAllJobs`...FIXME

`doCancelAllJobs` is used when `DAGSchedulerEventProcessLoop` is requested to handle an [AllJobsCancelled](DAGSchedulerEventProcessLoop.md#AllJobsCancelled) event and [onError](DAGSchedulerEventProcessLoop.md#onError).

### BeginEvent Event Handler { #handleBeginEvent }

```scala
handleBeginEvent(
  task: Task[_],
  taskInfo: TaskInfo): Unit
```

`handleBeginEvent`...FIXME

`handleBeginEvent` is used when `DAGSchedulerEventProcessLoop` is requested to handle a [BeginEvent](DAGSchedulerEvent.md#BeginEvent) event.

### Handling Task Completion Event { #handleTaskCompletion }

```scala
handleTaskCompletion(
  event: CompletionEvent): Unit
```

![DAGScheduler and CompletionEvent](../images/scheduler/dagscheduler-tasksetmanager.png)

`handleTaskCompletion` handles a [CompletionEvent](DAGSchedulerEvent.md#CompletionEvent).

`handleTaskCompletion` notifies the [OutputCommitCoordinator](../OutputCommitCoordinator.md) that a [task completed](../OutputCommitCoordinator.md#taskCompleted).

`handleTaskCompletion` finds the stage in the [stageIdToStage](#stageIdToStage) registry. If not found, `handleTaskCompletion` [postTaskEnd](#postTaskEnd) and quits.

`handleTaskCompletion` [updateAccumulators](#updateAccumulators).

`handleTaskCompletion` [announces task completion application-wide](#postTaskEnd).

`handleTaskCompletion` branches off per `TaskEndReason` (as `event.reason`).

TaskEndReason | Description
--------------|----------
 [Success](#handleTaskCompletion-Success) | Acts according to the type of the task that completed, i.e. [ShuffleMapTask](#handleTaskCompletion-Success-ShuffleMapTask) and [ResultTask](#handleTaskCompletion-Success-ResultTask)
 [Resubmitted](#handleTaskCompletion-Resubmitted) |
 _others_ |

#### Handling Successful Task Completion { #handleTaskCompletion-Success }

When a task has finished successfully (i.e. `Success` end reason), `handleTaskCompletion` marks the partition as no longer pending (i.e. the partition the task worked on is removed from `pendingPartitions` of the stage).

NOTE: A `Stage` tracks its own pending partitions using scheduler:Stage.md#pendingPartitions[`pendingPartitions` property].

`handleTaskCompletion` branches off given the type of the task that completed, i.e. [ShuffleMapTask](#handleTaskCompletion-Success-ShuffleMapTask) and [ResultTask](#handleTaskCompletion-Success-ResultTask).

##### Handling Successful ResultTask Completion { #handleTaskCompletion-Success-ResultTask }

For scheduler:ResultTask.md[ResultTask], the stage is assumed a scheduler:ResultStage.md[ResultStage].

`handleTaskCompletion` finds the `ActiveJob` associated with the `ResultStage`.

NOTE: scheduler:ResultStage.md[ResultStage] tracks the optional `ActiveJob` as scheduler:ResultStage.md#activeJob[`activeJob` property]. There could only be one active job for a `ResultStage`.

If there is _no_ job for the `ResultStage`, you should see the following INFO message in the logs:

```text
Ignoring result from [task] because its job has finished
```

Otherwise, when the `ResultStage` has a `ActiveJob`, `handleTaskCompletion` checks the status of the partition output for the partition the `ResultTask` ran for.

NOTE: `ActiveJob` tracks task completions in `finished` property with flags for every partition in a stage. When the flag for a partition is enabled (i.e. `true`), it is assumed that the partition has been computed (and no results from any `ResultTask` are expected and hence simply ignored).

CAUTION: FIXME Describe why could a partition has more `ResultTask` running.

`handleTaskCompletion` ignores the `CompletionEvent` when the partition has already been marked as completed for the stage and simply exits.

`handleTaskCompletion` scheduler:DAGScheduler.md#updateAccumulators[updates accumulators].

The partition for the `ActiveJob` (of the `ResultStage`) is marked as computed and the number of partitions calculated increased.

NOTE: `ActiveJob` tracks what partitions have already been computed and their number.

If the `ActiveJob` has finished (when the number of partitions computed is exactly the number of partitions in a stage) `handleTaskCompletion` does the following (in order):

1. scheduler:DAGScheduler.md#markStageAsFinished[Marks `ResultStage` computed].
2. scheduler:DAGScheduler.md#cleanupStateForJobAndIndependentStages[Cleans up after `ActiveJob` and independent stages].
3. Announces the job completion application-wide (by posting a SparkListener.md#SparkListenerJobEnd[SparkListenerJobEnd] to scheduler:LiveListenerBus.md[]).

In the end, `handleTaskCompletion` [notifies `JobListener` of the `ActiveJob` that the task succeeded](JobListener.md#taskSucceeded).

NOTE: A task succeeded notification holds the output index and the result.

When the notification throws an exception (because it runs user code), `handleTaskCompletion` [notifies `JobListener` about the failure](JobListener.md#jobFailed) (wrapping it inside a `SparkDriverExecutionException` exception).

##### Handling Successful ShuffleMapTask Completion { #handleTaskCompletion-Success-ShuffleMapTask }

For scheduler:ShuffleMapTask.md[ShuffleMapTask], the stage is assumed a  scheduler:ShuffleMapStage.md[ShuffleMapStage].

`handleTaskCompletion` scheduler:DAGScheduler.md#updateAccumulators[updates accumulators].

The task's result is assumed scheduler:MapStatus.md[MapStatus] that knows the executor where the task has finished.

You should see the following DEBUG message in the logs:

```text
ShuffleMapTask finished on [execId]
```

If the executor is registered in scheduler:DAGScheduler.md#failedEpoch[`failedEpoch` internal registry] and the epoch of the completed task is not greater than that of the executor (as in `failedEpoch` registry), you should see the following INFO message in the logs:

```text
Ignoring possibly bogus [task] completion from executor [executorId]
```

Otherwise, `handleTaskCompletion` scheduler:ShuffleMapStage.md#addOutputLoc[registers the `MapStatus` result for the partition with the stage] (of the completed task).

`handleTaskCompletion` does more processing only if the `ShuffleMapStage` is registered as still running (in scheduler:DAGScheduler.md#runningStages[`runningStages` internal registry]) and the scheduler:Stage.md#pendingPartitions[`ShuffleMapStage` stage has no pending partitions to compute].

The `ShuffleMapStage` is [marked as finished](#markStageAsFinished).

You should see the following INFO messages in the logs:

```text
looking for newly runnable stages
running: [runningStages]
waiting: [waitingStages]
failed: [failedStages]
```

`handleTaskCompletion` scheduler:MapOutputTrackerMaster.md#registerMapOutputs[registers the shuffle map outputs of the `ShuffleDependency` with `MapOutputTrackerMaster`] (with the epoch incremented) and scheduler:DAGScheduler.md#clearCacheLocs[clears internal cache of the stage's RDD block locations].

NOTE: scheduler:MapOutputTrackerMaster.md[MapOutputTrackerMaster] is given when scheduler:DAGScheduler.md#creating-instance[DAGScheduler is created].

If the scheduler:ShuffleMapStage.md#isAvailable[`ShuffleMapStage` stage is ready], all scheduler:ShuffleMapStage.md#mapStageJobs[active jobs of the stage] (aka _map-stage jobs_) are scheduler:DAGScheduler.md#markMapStageJobAsFinished[marked as finished] (with scheduler:MapOutputTrackerMaster.md#getStatistics[`MapOutputStatistics` from `MapOutputTrackerMaster` for the `ShuffleDependency`]).

NOTE: A `ShuffleMapStage` stage is ready (aka _available_) when all partitions have shuffle outputs, i.e. when their tasks have completed.

Eventually, `handleTaskCompletion` scheduler:DAGScheduler.md#submitWaitingChildStages[submits waiting child stages (of the ready `ShuffleMapStage`)].

If however the `ShuffleMapStage` is _not_ ready, you should see the following INFO message in the logs:

```text
Resubmitting [shuffleStage] ([shuffleStage.name]) because some of its tasks had failed: [missingPartitions]
```

In the end, `handleTaskCompletion` scheduler:DAGScheduler.md#submitStage[submits the `ShuffleMapStage` for execution].

#### TaskEndReason: Resubmitted { #handleTaskCompletion-Resubmitted }

For `Resubmitted` case, you should see the following INFO message in the logs:

```text
Resubmitted [task], so marking it as still running
```

The task (by `task.partitionId`) is added to the collection of pending partitions of the stage (using `stage.pendingPartitions`).

TIP: A stage knows how many partitions are yet to be calculated. A task knows about the partition id for which it was launched.

#### Task Failed with FetchFailed Exception { #handleTaskCompletion-FetchFailed }

```scala
FetchFailed(
  bmAddress: BlockManagerId,
  shuffleId: Int,
  mapId: Int,
  reduceId: Int,
  message: String)
extends TaskFailedReason
```

When `FetchFailed` happens, `stageIdToStage` is used to access the failed stage (using `task.stageId` and the `task` is available in `event` in `handleTaskCompletion(event: CompletionEvent)`). `shuffleToMapStage` is used to access the map stage (using `shuffleId`).

If `failedStage.latestInfo.attemptId != task.stageAttemptId`, you should see the following INFO in the logs:

```text
Ignoring fetch failure from [task] as it's from [failedStage] attempt [task.stageAttemptId] and there is a more recent attempt for that stage (attempt ID [failedStage.latestInfo.attemptId]) running
```

CAUTION: FIXME What does `failedStage.latestInfo.attemptId != task.stageAttemptId` mean?

And the case finishes. Otherwise, the case continues.

If the failed stage is in `runningStages`, the following INFO message shows in the logs:

```text
Marking [failedStage] ([failedStage.name]) as failed due to a fetch failure from [mapStage] ([mapStage.name])
```

`markStageAsFinished(failedStage, Some(failureMessage))` is called.

CAUTION: FIXME What does `markStageAsFinished` do?

If the failed stage is not in `runningStages`, the following DEBUG message shows in the logs:

```text
Received fetch failure from [task], but its from [failedStage] which is no longer running
```

When `disallowStageRetryForTest` is set, `abortStage(failedStage, "Fetch failure will not retry stage due to testing config", None)` is called.

CAUTION: FIXME Describe `disallowStageRetryForTest` and `abortStage`.

If the scheduler:Stage.md#failedOnFetchAndShouldAbort[number of fetch failed attempts for the stage exceeds the allowed number], the scheduler:DAGScheduler.md#abortStage[failed stage is aborted] with the reason:

```text
[failedStage] ([name]) has failed the maximum allowable number of times: 4. Most recent failure reason: [failureMessage]
```

If there are no failed stages reported (scheduler:DAGScheduler.md#failedStages[DAGScheduler.failedStages] is empty), the following INFO shows in the logs:

```text
Resubmitting [mapStage] ([mapStage.name]) and [failedStage] ([failedStage.name]) due to fetch failure
```

And the following code is executed:

```text
messageScheduler.schedule(
  new Runnable {
    override def run(): Unit = eventProcessLoop.post(ResubmitFailedStages)
  }, DAGScheduler.RESUBMIT_TIMEOUT, TimeUnit.MILLISECONDS)
```

CAUTION: FIXME What does the above code do?

For all the cases, the failed stage and map stages are both added to the internal scheduler:DAGScheduler.md#failedStages[registry of failed stages].

If `mapId` (in the `FetchFailed` object for the case) is provided, the map stage output is cleaned up (as it is broken) using `mapStage.removeOutputLoc(mapId, bmAddress)` and scheduler:MapOutputTracker.md#unregisterMapOutput[MapOutputTrackerMaster.unregisterMapOutput(shuffleId, mapId, bmAddress)] methods.

CAUTION: FIXME What does `mapStage.removeOutputLoc` do?

If `BlockManagerId` (as `bmAddress` in the `FetchFailed` object) is defined, `handleTaskCompletion` [notifies DAGScheduler that an executor was lost](#handleExecutorLost) (with `filesLost` enabled and `maybeEpoch` from the scheduler:Task.md#epoch[Task] that completed).

`handleTaskCompletion` is used when:

* [DAGSchedulerEventProcessLoop](DAGSchedulerEventProcessLoop.md) is requested to handle a [CompletionEvent](DAGSchedulerEvent.md#CompletionEvent) event.

### ExecutorAdded Event Handler { #handleExecutorAdded }

```scala
handleExecutorAdded(
  execId: String,
  host: String): Unit
```

`handleExecutorAdded`...FIXME

`handleExecutorAdded` is used when `DAGSchedulerEventProcessLoop` is requested to handle an [ExecutorAdded](DAGSchedulerEvent.md#ExecutorAdded) event.

### ExecutorLost Event Handler { #handleExecutorLost }

```scala
handleExecutorLost(
  execId: String,
  workerLost: Boolean): Unit
```

`handleExecutorLost` checks whether the input optional `maybeEpoch` is defined and if not requests the scheduler:MapOutputTracker.md#getEpoch[current epoch from `MapOutputTrackerMaster`].

NOTE: `MapOutputTrackerMaster` is passed in (as `mapOutputTracker`) when scheduler:DAGScheduler.md#creating-instance[DAGScheduler is created].

CAUTION: FIXME When is `maybeEpoch` passed in?

.DAGScheduler.handleExecutorLost
image::dagscheduler-handleExecutorLost.png[align="center"]

Recurring `ExecutorLost` events lead to the following repeating DEBUG message in the logs:

```
DEBUG Additional executor lost message for [execId] (epoch [currentEpoch])
```

NOTE: `handleExecutorLost` handler uses `DAGScheduler`'s `failedEpoch` and FIXME internal registries.

Otherwise, when the executor `execId` is not in the scheduler:DAGScheduler.md#failedEpoch[list of executor lost] or the executor failure's epoch is smaller than the input `maybeEpoch`, the executor's lost event is recorded in scheduler:DAGScheduler.md#failedEpoch[`failedEpoch` internal registry].

CAUTION: FIXME Describe the case above in simpler non-technical words. Perhaps change the order, too.

You should see the following INFO message in the logs:

```
INFO Executor lost: [execId] (epoch [epoch])
```

storage:BlockManagerMaster.md#removeExecutor[`BlockManagerMaster` is requested to remove the lost executor `execId`].

CAUTION: FIXME Review what's `filesLost`.

`handleExecutorLost` exits unless the `ExecutorLost` event was for a map output fetch operation (and the input `filesLost` is `true`) or [external shuffle service](../external-shuffle-service/index.md) is _not_ used.

In such a case, you should see the following INFO message in the logs:

```text
Shuffle files lost for executor: [execId] (epoch [epoch])
```

`handleExecutorLost` walks over all scheduler:ShuffleMapStage.md[ShuffleMapStage]s in scheduler:DAGScheduler.md#shuffleToMapStage[DAGScheduler's `shuffleToMapStage` internal registry] and do the following (in order):

1. `ShuffleMapStage.removeOutputsOnExecutor(execId)` is called
2. scheduler:MapOutputTrackerMaster.md#registerMapOutputs[MapOutputTrackerMaster.registerMapOutputs(shuffleId, stage.outputLocInMapOutputTrackerFormat(), changeEpoch = true)] is called.

In case scheduler:DAGScheduler.md#shuffleToMapStage[DAGScheduler's `shuffleToMapStage` internal registry] has no shuffles registered,  scheduler:MapOutputTrackerMaster.md#incrementEpoch[`MapOutputTrackerMaster` is requested to increment epoch].

Ultimatelly, DAGScheduler scheduler:DAGScheduler.md#clearCacheLocs[clears the internal cache of RDD partition locations].

`handleExecutorLost` is used when `DAGSchedulerEventProcessLoop` is requested to handle an [ExecutorLost](DAGSchedulerEvent.md#ExecutorLost) event.

### GettingResultEvent Event Handler { #handleGetTaskResult }

```scala
handleGetTaskResult(
  taskInfo: TaskInfo): Unit
```

`handleGetTaskResult`...FIXME

`handleGetTaskResult` is used when `DAGSchedulerEventProcessLoop` is requested to handle a [GettingResultEvent](DAGSchedulerEvent.md#GettingResultEvent) event.

### JobCancelled Event Handler { #handleJobCancellation }

```scala
handleJobCancellation(
  jobId: Int,
  reason: Option[String]): Unit
```

`handleJobCancellation` looks up the active job for the input job ID (in [jobIdToActiveJob](#jobIdToActiveJob) internal registry) and [fails it and all associated independent stages](#failJobAndIndependentStages) with failure reason:

```text
Job [jobId] cancelled [reason]
```

When the input job ID is not found, `handleJobCancellation` prints out the following DEBUG message to the logs:

```text
Trying to cancel unregistered job [jobId]
```

`handleJobCancellation` is used when `DAGScheduler` is requested to handle a [JobCancelled](DAGSchedulerEvent.md#JobCancelled) event, [doCancelAllJobs](#doCancelAllJobs), [handleJobGroupCancelled](#handleJobGroupCancelled), [handleStageCancellation](#handleStageCancellation).

### JobGroupCancelled Event Handler { #handleJobGroupCancelled }

```scala
handleJobGroupCancelled(
  groupId: String): Unit
```

`handleJobGroupCancelled` finds active jobs in a group and cancels them.

Internally, `handleJobGroupCancelled` computes all the active jobs (registered in the internal [collection of active jobs](#activeJobs)) that have `spark.jobGroup.id` scheduling property set to `groupId`.

`handleJobGroupCancelled` then [cancels every active job](#handleJobCancellation) in the group one by one and the cancellation reason:

```text
part of cancelled job group [groupId]
```

`handleJobGroupCancelled` is used when `DAGScheduler` is requested to handle [JobGroupCancelled](DAGSchedulerEvent.md#JobGroupCancelled) event.

### Handling JobSubmitted Event { #handleJobSubmitted }

```scala
handleJobSubmitted(
  jobId: Int,
  finalRDD: RDD[_],
  func: (TaskContext, Iterator[_]) => _,
  partitions: Array[Int],
  callSite: CallSite,
  listener: JobListener,
  properties: Properties): Unit
```

`handleJobSubmitted` [creates a ResultStage](#createResultStage) (`finalStage`) for the given [RDD](../rdd/RDD.md), `func`, `partitions`, `jobId` and `callSite`.

??? danger "BarrierJobSlotsNumberCheckFailed Exception"
    [Creating a ResultStage](#createResultStage) may fail with a [BarrierJobSlotsNumberCheckFailed](#handleJobSubmitted-BarrierJobSlotsNumberCheckFailed) exception.

![DAGScheduler.handleJobSubmitted Method](../images/scheduler/dagscheduler-handleJobSubmitted.png)

`handleJobSubmitted` removes the given `jobId` from the [barrierJobIdToNumTasksCheckFailures](#barrierJobIdToNumTasksCheckFailures).

`handleJobSubmitted` creates an [ActiveJob](ActiveJob.md) for the [ResultStage](ResultStage.md) (with the given `jobId`, the `callSite`, the [JobListener](JobListener.md) and the `properties`).

`handleJobSubmitted` [clears the internal cache of RDD partition locations](#clearCacheLocs).

??? note "FIXME Why is this clearing here so important?"

`handleJobSubmitted` prints out the following INFO messages to the logs (with [missingParentStages](#getMissingParentStages)):

```text
Got job [id] ([callSite]) with [number] output partitions
Final stage: [finalStage] ([name])
Parents of final stage: [parents]
Missing parents: [missingParentStages]
```

`handleJobSubmitted` registers the new `ActiveJob` in [jobIdToActiveJob](#jobIdToActiveJob) and [activeJobs](#activeJobs) internal registries.

`handleJobSubmitted` requests the `ResultStage` to [associate itself with the ActiveJob](ResultStage.md#setActiveJob).

`handleJobSubmitted` uses the [jobIdToStageIds](#jobIdToStageIds) internal registry to find all registered stages for the given `jobId`. `handleJobSubmitted` uses the [stageIdToStage](#stageIdToStage) internal registry to request the `Stages` for the [latestInfo](Stage.md#latestInfo).

In the end, `handleJobSubmitted` posts a [SparkListenerJobStart](../SparkListener.md#SparkListenerJobStart) message to the [LiveListenerBus](#listenerBus) and [submits the ResultStage](#submitStage).

---

`handleJobSubmitted` is used when:

* `DAGSchedulerEventProcessLoop` is requested to handle a [JobSubmitted](DAGSchedulerEvent.md#JobSubmitted) event

#### BarrierJobSlotsNumberCheckFailed { #handleJobSubmitted-BarrierJobSlotsNumberCheckFailed }

In case of a [BarrierJobSlotsNumberCheckFailed](../barrier-execution-mode/BarrierJobSlotsNumberCheckFailed.md) exception while [creating a ResultStage](#createResultStage), `handleJobSubmitted` increments the number of failures in the [barrierJobIdToNumTasksCheckFailures](#barrierJobIdToNumTasksCheckFailures) for the given `jobId`.

`handleJobSubmitted` prints out the following WARN message to the logs (with [spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures](../configuration-properties.md#spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures)):

```text
Barrier stage in job [jobId] requires [requiredConcurrentTasks] slots, but only [maxConcurrentTasks] are available. Will retry up to [maxFailures] more times
```

If the number of failures is below the [spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures](../configuration-properties.md#spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures) threshold, `handleJobSubmitted` requests the [messageScheduler](#messageScheduler) to schedule a one-shot task that requests the [DAGSchedulerEventProcessLoop](#eventProcessLoop) to post a `JobSubmitted` event (after [spark.scheduler.barrier.maxConcurrentTasksCheck.interval](../configuration-properties.md#spark.scheduler.barrier.maxConcurrentTasksCheck.interval) seconds).

!!! note
    Posting a `JobSubmitted` event is to request the `DAGScheduler` to re-consider the request, hoping that there will be enough resources to fulfill the resource requirements of a barrier job.

Otherwise, if the number of failures crossed the [spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures](../configuration-properties.md#spark.scheduler.barrier.maxConcurrentTasksCheck.maxFailures) threshold, `handleJobSubmitted` removes the `jobId` from the [barrierJobIdToNumTasksCheckFailures](#barrierJobIdToNumTasksCheckFailures) and informs the given [JobListener](JobListener.md) that the [jobFailed](JobListener.md#jobFailed).

### MapStageSubmitted { #handleMapStageSubmitted }

```scala
handleMapStageSubmitted(
  jobId: Int,
  dependency: ShuffleDependency[_, _, _],
  callSite: CallSite,
  listener: JobListener,
  properties: Properties): Unit
```

![MapStageSubmitted Event Handling](../images/scheduler/scheduler-handlemapstagesubmitted.png)

!!! note
    `MapStageSubmitted` event processing is very similar to [JobSubmitted](#JobSubmitted) event's.

`handleMapStageSubmitted` [finds or creates a new ShuffleMapStage](#getOrCreateShuffleMapStage) for the given [ShuffleDependency](../rdd/ShuffleDependency.md) and `jobId`.

`handleMapStageSubmitted` creates an [ActiveJob](ActiveJob.md) (with the given `jobId`, the `ShuffleMapStage`, the given `JobListener`).

`handleMapStageSubmitted` [clears the internal cache of RDD partition locations](#clearCacheLocs).

`handleMapStageSubmitted` prints out the following INFO messages to the logs:

```text
Got map stage job [id] ([callSite]) with [number] output partitions
Final stage: [stage] ([name])
Parents of final stage: [parents]
Missing parents: [missingParentStages]
```

`handleMapStageSubmitted` adds the new `ActiveJob` to [jobIdToActiveJob](#jobIdToActiveJob) and [activeJobs](#activeJobs) internal registries, and the [ShuffleMapStage](ShuffleMapStage.md#addActiveJob).

!!! note
    `ShuffleMapStage` can have multiple `ActiveJob`s registered.

`handleMapStageSubmitted` [finds all the registered stages for the input `jobId`](#jobIdToStageIds) and collects [their latest `StageInfo`](Stage.md#latestInfo).

In the end, `handleMapStageSubmitted` posts a [SparkListenerJobStart](../SparkListener.md#SparkListenerJobStart) event to the [LiveListenerBus](#listenerBus) and [submits the ShuffleMapStage](#submitStage).

When the [ShuffleMapStage is available](ShuffleMapStage.md#isAvailable) already, `handleMapStageSubmitted` [marks the job finished](#markMapStageJobAsFinished).

---

When `handleMapStageSubmitted` could not find or create a `ShuffleMapStage`, `handleMapStageSubmitted` prints out the following WARN message to the logs.

```text
Creating new stage failed due to exception - job: [id]
```

`handleMapStageSubmitted` [notifies the JobListener about the job failure](JobListener.md#jobFailed) and exits.

---

`handleMapStageSubmitted` is used when:

* [DAGSchedulerEventProcessLoop](DAGSchedulerEventProcessLoop.md) is requested to handle a [MapStageSubmitted](DAGSchedulerEvent.md#MapStageSubmitted) event

### ResubmitFailedStages Event Handler { #resubmitFailedStages }

```scala
resubmitFailedStages(): Unit
```

`resubmitFailedStages` iterates over the internal [collection of failed stages](#failedStages) and [submits](#submitStage) them.

!!! note
    `resubmitFailedStages` does nothing when there are no [failed stages reported](#failedStages).

`resubmitFailedStages` prints out the following INFO message to the logs:

```text
Resubmitting failed stages
```

`resubmitFailedStages` [clears the internal cache of RDD partition locations](#clearCacheLocs) and makes a copy of the [collection of failed stages](#failedStages) to track failed stages afresh.

!!! note
    At this point DAGScheduler has no failed stages reported.

The previously-reported failed stages are sorted by the corresponding job ids in incremental order and [resubmitted](#submitStage).

`resubmitFailedStages` is used when `DAGSchedulerEventProcessLoop` is requested to handle a [ResubmitFailedStages](DAGSchedulerEvent.md#ResubmitFailedStages) event.

### SpeculativeTaskSubmitted Event Handler { #handleSpeculativeTaskSubmitted }

```scala
handleSpeculativeTaskSubmitted(): Unit
```

`handleSpeculativeTaskSubmitted`...FIXME

`handleSpeculativeTaskSubmitted` is used when `DAGSchedulerEventProcessLoop` is requested to handle a [SpeculativeTaskSubmitted](DAGSchedulerEvent.md#SpeculativeTaskSubmitted) event.

### StageCancelled Event Handler { #handleStageCancellation }

```scala
handleStageCancellation(): Unit
```

`handleStageCancellation`...FIXME

`handleStageCancellation` is used when `DAGSchedulerEventProcessLoop` is requested to handle a [StageCancelled](DAGSchedulerEvent.md#StageCancelled) event.

### TaskSetFailed Event Handler { #handleTaskSetFailed }

```scala
handleTaskSetFailed(): Unit
```

`handleTaskSetFailed`...FIXME

`handleTaskSetFailed` is used when `DAGSchedulerEventProcessLoop` is requested to handle a [TaskSetFailed](DAGSchedulerEvent.md#TaskSetFailed) event.

### WorkerRemoved Event Handler { #handleWorkerRemoved }

```scala
handleWorkerRemoved(
  workerId: String,
  host: String,
  message: String): Unit
```

`handleWorkerRemoved`...FIXME

`handleWorkerRemoved` is used when `DAGSchedulerEventProcessLoop` is requested to handle a [WorkerRemoved](DAGSchedulerEvent.md#WorkerRemoved) event.

## Internal Properties { #internal-properties }

### failedEpoch { #failedEpoch }

The lookup table of lost executors and the epoch of the event.

### failedStages { #failedStages }

Stages that failed due to fetch failures (when a DAGSchedulerEventProcessLoop.md#handleTaskCompletion-FetchFailed[task fails with `FetchFailed` exception]).

### jobIdToActiveJob { #jobIdToActiveJob }

The lookup table of ``ActiveJob``s per job id.

### jobIdToStageIds { #jobIdToStageIds }

The lookup table of all stages per `ActiveJob` id

### nextJobId Counter { #nextJobId }

```scala
nextJobId: AtomicInteger
```

`nextJobId` is a Java [AtomicInteger]({{ java.api }}/java/util/concurrent/atomic/AtomicInteger.html) for job IDs.

`nextJobId` starts at `0`.

Used when `DAGScheduler` is requested for [numTotalJobs](#numTotalJobs), to [submitJob](#submitJob), [runApproximateJob](#runApproximateJob) and [submitMapStage](#submitMapStage).

### nextStageId { #nextStageId }

The next stage id counting from `0`.

Used when DAGScheduler creates a [shuffle map stage](#createShuffleMapStage) and a [result stage](#createResultStage). It is the key in [stageIdToStage](#stageIdToStage).

### runningStages { #runningStages }

The set of stages that are currently "running".

A stage is added when [submitMissingTasks](#submitMissingTasks) gets executed (without first checking if the stage has not already been added).

### shuffleIdToMapStage { #shuffleIdToMapStage }

A lookup table of [ShuffleMapStage](ShuffleMapStage.md)s by [ShuffleDependency](../rdd/ShuffleDependency.md)

### stageIdToStage { #stageIdToStage }

A lookup table of stages by stage ID

Used when DAGScheduler [creates a shuffle map stage](#createShuffleMapStage), [creates a result stage](#createResultStage), [cleans up job state and independent stages](#cleanupStateForJobAndIndependentStages), is informed that [a task is started](DAGSchedulerEventProcessLoop.md#handleBeginEvent), [a taskset has failed](DAGSchedulerEventProcessLoop.md#handleTaskSetFailed), [a job is submitted (to compute a `ResultStage`)](DAGSchedulerEventProcessLoop.md#handleJobSubmitted), [a map stage was submitted](DAGSchedulerEventProcessLoop.md#handleMapStageSubmitted), [a task has completed](DAGSchedulerEventProcessLoop.md#handleTaskCompletion) or [a stage was cancelled](DAGSchedulerEventProcessLoop.md#handleStageCancellation), [updates accumulators](#updateAccumulators), [aborts a stage](#abortStage) and [fails a job and independent stages](#failJobAndIndependentStages).

### waitingStages { #waitingStages }

Stages with parents to be computed

## Event Posting Methods { #event-posting-methods }

### Posting AllJobsCancelled { #cancelAllJobs }

Posts an [AllJobsCancelled](DAGSchedulerEvent.md#AllJobsCancelled)

Used when `SparkContext` is requested to [cancel all running or scheduled Spark jobs](../SparkContext.md#cancelAllJobs)

### Posting JobCancelled { #cancelJob }

Posts a [JobCancelled](DAGSchedulerEvent.md#JobCancelled)

Used when [SparkContext](../SparkContext.md#cancelJob) or [JobWaiter](JobWaiter.md) are requested to cancel a Spark job

### Posting JobGroupCancelled { #cancelJobGroup }

Posts a [JobGroupCancelled](DAGSchedulerEvent.md#JobGroupCancelled)

Used when `SparkContext` is requested to [cancel a job group](../SparkContext.md#cancelJobGroup)

### Posting StageCancelled { #cancelStage }

Posts a [StageCancelled](DAGSchedulerEvent.md#StageCancelled)

Used when `SparkContext` is requested to [cancel a stage](../SparkContext.md#cancelStage)

### Posting ExecutorAdded { #executorAdded }

Posts an [ExecutorAdded](DAGSchedulerEvent.md#ExecutorAdded)

Used when `TaskSchedulerImpl` is requested to [handle resource offers](TaskSchedulerImpl.md#resourceOffers) (and a new executor is found in the resource offers)

### Posting ExecutorLost { #executorLost }

Posts a [ExecutorLost](DAGSchedulerEvent.md#ExecutorLost)

Used when `TaskSchedulerImpl` is requested to [handle a task status update](TaskSchedulerImpl.md#statusUpdate) (and a task gets lost which is used to indicate that the executor got broken and hence should be considered lost) or [executorLost](TaskSchedulerImpl.md#executorLost)

### Posting JobSubmitted { #runApproximateJob }

Posts a [JobSubmitted](DAGSchedulerEvent.md#JobSubmitted)

Used when `SparkContext` is requested to [run an approximate job](../SparkContext.md#runApproximateJob)

### Posting SpeculativeTaskSubmitted { #speculativeTaskSubmitted }

Posts a [SpeculativeTaskSubmitted](DAGSchedulerEvent.md#SpeculativeTaskSubmitted)

Used when `TaskSetManager` is requested to [checkAndSubmitSpeculatableTask](TaskSetManager.md#checkAndSubmitSpeculatableTask)

### Posting CompletionEvent { #taskEnded }

Posts a [CompletionEvent](DAGSchedulerEvent.md#CompletionEvent)

Used when `TaskSetManager` is requested to [handleSuccessfulTask](TaskSetManager.md#handleSuccessfulTask), [handleFailedTask](TaskSetManager.md#handleFailedTask), and [executorLost](TaskSetManager.md#executorLost)

### Posting GettingResultEvent { #taskGettingResult }

Posts a [GettingResultEvent](DAGSchedulerEvent.md#GettingResultEvent)

Used when `TaskSetManager` is requested to [handle a task fetching result](TaskSetManager.md#handleTaskGettingResult)

### Posting TaskSetFailed { #taskSetFailed }

Posts a [TaskSetFailed](DAGSchedulerEvent.md#TaskSetFailed)

Used when `TaskSetManager` is requested to [abort](TaskSetManager.md#abort)

### Posting BeginEvent { #taskStarted }

Posts a [BeginEvent](DAGSchedulerEvent.md#BeginEvent)

Used when `TaskSetManager` is requested to [start a task](TaskSetManager.md#resourceOffer)

### Posting WorkerRemoved { #workerRemoved }

Posts a [WorkerRemoved](DAGSchedulerEvent.md#WorkerRemoved)

Used when `TaskSchedulerImpl` is requested to [handle a removed worker event](TaskSchedulerImpl.md#workerRemoved)

## Updating Accumulators of Completed Tasks { #updateAccumulators }

```scala
updateAccumulators(
  event: CompletionEvent): Unit
```

`updateAccumulators` merges the partial values of accumulators from a completed task (based on the given [CompletionEvent](DAGSchedulerEvent.md#CompletionEvent)) into their "source" accumulators on the driver.

For every [AccumulatorV2](DAGSchedulerEvent.md#CompletionEvent-accumUpdates) update (in the given [CompletionEvent](DAGSchedulerEvent.md#CompletionEvent)), `updateAccumulators` [finds the corresponding accumulator on the driver](../accumulators/AccumulatorContext.md#get) and requests the `AccumulatorV2` to [merge the updates](../accumulators/AccumulatorV2.md#merge).

`updateAccumulators`...FIXME

For named accumulators with the update value being a non-zero value, i.e. not `Accumulable.zero`:

* `stage.latestInfo.accumulables` for the `AccumulableInfo.id` is set
* `CompletionEvent.taskInfo.accumulables` has a new [AccumulableInfo](../accumulators/AccumulableInfo.md) added.

CAUTION: FIXME Where are `Stage.latestInfo.accumulables` and `CompletionEvent.taskInfo.accumulables` used?

`updateAccumulators` is used when `DAGScheduler` is requested to [handle a task completion](#handleTaskCompletion).

## Posting SparkListenerTaskEnd (at Task Completion) { #postTaskEnd }

```scala
postTaskEnd(
  event: CompletionEvent): Unit
```

`postTaskEnd` [reconstructs task metrics](../executor/TaskMetrics.md#fromAccumulators) (from the accumulator updates in the `CompletionEvent`).

In the end, `postTaskEnd` creates a [SparkListenerTaskEnd](../SparkListenerTaskEnd.md) and requests the [LiveListenerBus](#listenerBus) to [post it](LiveListenerBus.md#post).

`postTaskEnd` is used when:

* `DAGScheduler` is requested to [handle a task completion](#handleTaskCompletion)

## checkBarrierStageWithNumSlots { #checkBarrierStageWithNumSlots }

```scala
checkBarrierStageWithNumSlots(
  rdd: RDD[_],
  rp: ResourceProfile): Unit
```

??? note "Noop for Non-Barrier RDDs"
    Unless the given `RDD` is [isBarrier](../rdd/RDD.md#isBarrier), `checkBarrierStageWithNumSlots` does nothing (is a _noop_).

`checkBarrierStageWithNumSlots` requests the given `RDD` for the [number of partitions](../rdd/RDD.md#getNumPartitions).

`checkBarrierStageWithNumSlots` requests the [SparkContext](#sc) for the [maximum number of concurrent tasks](../SparkContext.md#maxNumConcurrentTasks) for the given [ResourceProfile](../stage-level-scheduling/ResourceProfile.md).

If the number of partitions (based on the [RDD](../rdd/RDD.md#getNumPartitions)) is greater than the maximum number of concurrent tasks (based on the [ResourceProfile](../SparkContext.md#maxNumConcurrentTasks)), `checkBarrierStageWithNumSlots` reports a [BarrierJobSlotsNumberCheckFailed](../SparkCoreErrors.md#numPartitionsGreaterThanMaxNumConcurrentTasksError) exception.

---

`checkBarrierStageWithNumSlots` is used when:

* `DAGScheduler` is requested to create a [ShuffleMapStage](#createShuffleMapStage) or a [ResultStage](#createResultStage) stage

## Utilities { #utilities }

!!! danger
    The section includes (_hides_) utility methods that do not really contribute to the understanding of how `DAGScheduler` works internally.

    It's very likely they should not even be part of this page.

### Finding Shuffle Dependencies and ResourceProfiles of RDD { #getShuffleDependenciesAndResourceProfiles }

```scala
getShuffleDependenciesAndResourceProfiles(
  rdd: RDD[_]): (HashSet[ShuffleDependency[_, _, _]], HashSet[ResourceProfile])
```

`getShuffleDependenciesAndResourceProfiles` returns the direct [ShuffleDependencies](../rdd/RDD.md#dependencies) and all the [ResourceProfiles](../rdd/RDD.md#getResourceProfile) of the given [RDD](../rdd/RDD.md) and parent non-shuffle `RDD`s, if available.

---

`getShuffleDependenciesAndResourceProfiles` collects [ResourceProfiles](../rdd/RDD.md#getResourceProfile) of the given [RDD](../rdd/RDD.md) and any parent `RDD`s, if available.

`getShuffleDependenciesAndResourceProfiles` collects direct [ShuffleDependencies](../rdd/RDD.md#dependencies) of the given [RDD](../rdd/RDD.md) and any parent `RDD`s of non-`ShuffleDependency`ies, if available.

---

`getShuffleDependenciesAndResourceProfiles` is used when:

* `DAGScheduler` is requested to create a [ShuffleMapStage](#createShuffleMapStage) and a [ResultStage](#createResultStage), and for the [missing ShuffleDependencies of a RDD](#getMissingAncestorShuffleDependencies)

## Logging { #logging }

Enable `ALL` logging level for `org.apache.spark.scheduler.DAGScheduler` logger to see what happens inside.

Add the following line to `conf/log4j2.properties`:

```text
logger.DAGScheduler.name = org.apache.spark.scheduler.DAGScheduler
logger.DAGScheduler.level = all
```

Refer to [Logging](../spark-logging.md).
