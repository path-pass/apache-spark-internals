# Task { #task }

`Task` 是最小独立[执行单元](#implementations)的[抽象](#contract)，[执行](#run)这些单元即可计算 RDD 分区。

![任务是 RDD 分区在运行时的表示](../images/scheduler/spark-rdd-partitions-job-stage-tasks.png)

## 契约 { #contract }

### <span id="runTask"> 运行任务 { #running-task }

```scala
runTask(
  context: TaskContext): T
```

在 [TaskContext](TaskContext.md) 中运行任务

调用 `Task` 的 [run](#run) 时使用

## 实现 { #implementations }

* [ResultTask](ResultTask.md)
* [ShuffleMapTask](ShuffleMapTask.md)

## 创建实例 { #creating-instance }

创建 `Task` 需要以下参数：

* <span id="stageId"> [Stage](Stage.md) ID
* <span id="stageAttemptId"> 阶段执行尝试 ID
* <span id="partitionId"> 要计算的 [Partition](../rdd/Partition.md) 的 ID
* <span id="localProperties"> [本地属性](../SparkContext.md#localProperties)
* <span id="serializedTaskMetrics"> 序列化后的 [TaskMetrics](../executor/TaskMetrics.md)（`Array[Byte]`）
* <span id="jobId"> [ActiveJob](ActiveJob.md) ID（默认值：`None`）
* <span id="appId"> 应用程序 ID（默认值：`None`）
* <span id="appAttemptId"> 应用程序尝试 ID（默认值：`None`）
* [isBarrier](#isBarrier) 标志

以下情况会创建 `Task`：

* 请求 `DAGScheduler` [提交阶段中缺失的任务](DAGScheduler.md#submitMissingTasks)时

??? note "抽象类"
    `Task` 是抽象类，不能直接创建。创建 Task 的[具体实现](#implementations)时，会间接创建它。

### isBarrier 标志 { #isBarrier }

[创建](#creating-instance) `Task` 时可以传入 `isBarrier` 标志。如果没有传入，`isBarrier` 默认为禁用，即 `false`。

`isBarrier` 标志表示该 `Task` 是否属于[屏障执行模式](../barrier-execution-mode/index.md)中的[屏障阶段](../barrier-execution-mode/index.md#barrier-stage)。

以下情况会使用 `isBarrier` 标志：

* 针对 `FetchFailed` 任务调用 `DAGScheduler` 的 [handleTaskCompletion](DAGScheduler.md#handleTaskCompletion)以使父阶段失败，并在某个屏障任务失败时重试屏障阶段时
* 调用 `Task` 的 [run](#run)，创建 [BarrierTaskContext](../barrier-execution-mode/BarrierTaskContext.md) 时
* 调用 `TaskSetManager` 的 [isBarrier](TaskSetManager.md#isBarrier) 和 [handleFailedTask](TaskSetManager.md#handleFailedTask) 时

## <span id="taskMemoryManager"><span id="setTaskMemoryManager"> TaskMemoryManager { #taskmemorymanager }

请求 `TaskRunner` [运行任务](../executor/TaskRunner.md#run)时，`TaskRunner` 会先对待[执行](#run)的任务进行反序列化，随后立即向 `Task` 传入一个 [TaskMemoryManager](../memory/TaskMemoryManager.md)。

调用 [run](#run) 时，`Task` 使用该 `TaskMemoryManager` 创建 [TaskContextImpl](TaskContextImpl.md)。

## <span id="Serializable"> Serializable { #serializable }

`Task` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable.html)），因此可以序列化为字节，再通过网络从 driver 发送到 executor 上执行。

## <span id="preferredLocations"> 首选位置 { #preferred-locations }

```scala
preferredLocations: Seq[TaskLocation]
```

[TaskLocation](TaskLocation.md) 表示执行该任务的首选位置，即 executor。

默认为空，即没有定义任务位置偏好，表示任务可以在任意 executor 上启动。

!!! note
    由 Task 的[具体实现](#implementations)定义，即 [ShuffleMapTask](ShuffleMapTask.md#preferredLocations) 和 [ResultTask](ResultTask.md#preferredLocations)。

请求 `TaskSetManager` [将任务登记为待执行任务](TaskSetManager.md#addPendingTask)以及调用它的 [dequeueSpeculativeTask](TaskSetManager.md#dequeueSpeculativeTask) 时，会使用 `preferredLocations`。

## 运行任务 { #run }

```scala
run(
  taskAttemptId: Long,
  attemptNumber: Int,
  metricsSystem: MetricsSystem,
  resources: Map[String, ResourceInformation],
  plugins: Option[PluginContainer]): T
```

`run` 向 [BlockManager](../SparkEnv.md#blockManager) [注册该任务尝试](../storage/BlockManager.md#registerTask)。

`run` 创建一个 [TaskContextImpl](TaskContextImpl.md)；如果给定的 `isBarrier` 标志已启用，还可能创建一个 [BarrierTaskContext](../barrier-execution-mode/BarrierTaskContext.md)。随后，`run` 将相应的上下文设为该任务的 [TaskContext](TaskContext.md#setTaskContext)。

`run` 检查 [_killed](#_killed) 标志；如果已启用，就在禁用 `interruptThread` 标志的情况下[杀死该任务](#kill)。

`run` 创建并设置一个 Hadoop `CallerContext`。

`run` 通知给定的 `PluginContainer` [任务已启动](../plugins/PluginContainer.md#onTaskStart)。

`run` [运行该任务](#runTask)。

!!! note
    此时就会执行自定义 `Task` 的 [runTask](#runTask)。

最后，无论最终结果是成功还是失败，`run` 都会[通知 `TaskContextImpl` 任务已完成](TaskContextImpl.md#markTaskCompleted)。

如果出现任何异常，`run` 会[通知 `TaskContextImpl` 任务已失败](TaskContextImpl.md#markTaskFailed)。`run` 会针对 `ON_HEAP` 和 `OFF_HEAP` 两种内存模式，[请求 `MemoryStore` 释放该任务的展开内存](../storage/MemoryStore.md#releaseUnrollMemoryForThisTask)。

!!! note
    `run` 通过 `SparkEnv` 获取当前的 [BlockManager](../SparkEnv.md#blockManager)，再借助它访问 [MemoryStore](../storage/BlockManager.md#memoryStore)。

`run` [请求 `MemoryManager` 唤醒所有正在等待释放执行内存的任务，让它们重新尝试获取内存](../memory/MemoryManager.md)。

`run` [清除该任务的 `TaskContext`](TaskContext.md#unset)。

!!! note
    `run` 通过 `SparkEnv` 获取当前的 [MemoryManager](../SparkEnv.md#memoryManager)。

---

以下情况会使用 `run`：

* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run) 时：请求 `Executor` [启动任务](../executor/Executor.md#launchTask)后，稍后会在 "Executor task launch worker" 线程池中调用 `TaskRunner` 的 run

## <span id="states"><span id="TaskState"> 任务状态 { #task-states }

`Task` 可以处于以下状态之一，由枚举 `TaskState` 描述：

* `LAUNCHING`
* `RUNNING`：任务正在启动。
* `FINISHED`：任务已完成，并带有序列化后的结果。
* `FAILED`：任务失败，例如出现 [FetchFailedException](../shuffle/FetchFailedException.md)、`CommitDeniedException` 或任何 `Throwable` 时
* `KILLED`：executor 杀死了任务。
* `LOST`

这些状态是 `org.apache.spark.TaskState` 的取值。

!!! note
    任务状态更新由 executor 通过 [ExecutorBackend](../executor/ExecutorBackend.md) 发送给 driver。

任务处于 `FINISHED`、`FAILED`、`KILLED` 或 `LOST` 中的任一状态时，就视为已结束。

`LOST` 和 `FAILED` 状态被视为失败。

## <span id="collectAccumulatorUpdates"> 收集累加器的最新值 { #collecting-latest-values-of-accumulators }

```scala
collectAccumulatorUpdates(
  taskFailed: Boolean = false): Seq[AccumulableInfo]
```

`collectAccumulatorUpdates` 从任务中收集内部和外部累加器的最新值，并以 [AccumulableInfo](../accumulators/AccumulableInfo.md) 集合的形式返回。

在内部，`collectAccumulatorUpdates` [获取 `TaskMetrics`](TaskContextImpl.md#taskMetrics)。

!!! note
    `collectAccumulatorUpdates` 通过 [TaskContextImpl](#context) 访问任务的 `TaskMetrics`。

`collectAccumulatorUpdates` 收集以下累加器的最新值：

* 当前值不是零值的[内部累加器](../executor/TaskMetrics.md#internalAccums)，以及 `RESULT_SIZE` 累加器，无论其值是否为零值。

* [外部累加器](../executor/TaskMetrics.md#externalAccums)：当 `taskFailed` 为 `false` 时收集全部外部累加器；否则只收集[任务失败时也应计入](../accumulators/index.md#countFailedValues)的外部累加器。

如果 [TaskContextImpl](#context) 尚未初始化，`collectAccumulatorUpdates` 返回空集合。

[`TaskRunner` 运行任务](../executor/TaskRunner.md#run)并把任务的最终结果发回 driver 时，会使用 `collectAccumulatorUpdates`。

## <span id="kill"> 杀死任务 { #killing-task }

```scala
kill(
  interruptThread: Boolean): Unit
```

`kill` 把任务标记为待杀死，即把内部标志 `_killed` 设为 `true`。

如果设置了 `context`，`kill` 会调用 [TaskContextImpl.markInterrupted](TaskContextImpl.md#markInterrupted)。

如果启用了 `interruptThread` 并且内部的 `taskThread` 可用，`kill` 会中断该线程。

!!! caution

    FIXME 什么情况下 `context` 和 `interruptThread` 可能没有设置？
