# TaskRunner { #taskrunner }

`TaskRunner` 是用于[运行任务](#run)的 **执行线程**。

![Executor 创建并运行 TaskRunner](../images/executor/TaskRunner.png)

!!! note "内部类"
    `TaskRunner` 是 [Executor](Executor.md) 的内部类，可以完全访问其内部注册表。

`TaskRunner` 是一个 [java.lang.Runnable]({{ java.api }}/java/lang/Runnable.html)，因此一旦 [TaskRunner 执行完毕](#run)，就不能再次启动。

## 创建实例 { #creating-instance }

创建 `TaskRunner` 需要以下参数：

* <span id="execBackend"> [ExecutorBackend](ExecutorBackend.md)（管理该 TaskRunner 所属的 [Executor](Executor.md)）
* <span id="taskDescription"><span id="taskId"> [TaskDescription](../scheduler/TaskDescription.md)
* [PluginContainer](#plugins)

以下情况会创建 `TaskRunner`：

* 请求 `Executor` [启动任务](Executor.md#launchTask)时

## <span id="plugins"> PluginContainer { #plugincontainer }

[创建](#creating-instance) `TaskRunner` 时可能会传入一个 [PluginContainer](../plugins/PluginContainer.md)。

调用 `TaskRunner` 的 [run](#run) 时会用到该 `PluginContainer`，并将其传给 [Task](#task) 的 [run](../scheduler/Task.md#run) 方法。

## 演示 { #demo }

```text
./bin/spark-shell --conf spark.driver.maxResultSize=1m
```

```text
scala> println(sc.version)
3.0.1
```

```text
val maxResultSize = sc.getConf.get("spark.driver.maxResultSize")
assert(maxResultSize == "1m")
```

```text
val rddOver1m = sc.range(0, 1024 * 1024 + 10, 1)
```

```text
scala> rddOver1m.collect
ERROR TaskSetManager: Total size of serialized results of 2 tasks (1030.8 KiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)
ERROR TaskSetManager: Total size of serialized results of 3 tasks (1546.2 KiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)
ERROR TaskSetManager: Total size of serialized results of 4 tasks (2.0 MiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)
WARN TaskSetManager: Lost task 7.0 in stage 0.0 (TID 7, 192.168.68.105, executor driver): TaskKilled (Tasks result size has exceeded maxResultSize)
WARN TaskSetManager: Lost task 5.0 in stage 0.0 (TID 5, 192.168.68.105, executor driver): TaskKilled (Tasks result size has exceeded maxResultSize)
WARN TaskSetManager: Lost task 12.0 in stage 0.0 (TID 12, 192.168.68.105, executor driver): TaskKilled (Tasks result size has exceeded maxResultSize)
ERROR TaskSetManager: Total size of serialized results of 5 tasks (2.5 MiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)
WARN TaskSetManager: Lost task 8.0 in stage 0.0 (TID 8, 192.168.68.105, executor driver): TaskKilled (Tasks result size has exceeded maxResultSize)
...
org.apache.spark.SparkException: Job aborted due to stage failure: Total size of serialized results of 2 tasks (1030.8 KiB) is bigger than spark.driver.maxResultSize (1024.0 KiB)
  at org.apache.spark.scheduler.DAGScheduler.failJobAndIndependentStages(DAGScheduler.scala:2059)
  ...
```

## <span id="threadName"> 线程名 { #thread-name }

`TaskRunner` 使用以下线程名（其中包含 [TaskDescription](#taskDescription) 的 [taskId](#taskId)）：

```text
Executor task launch worker for task [taskId]
```

## <span id="run"> 运行任务 { #running-task }

```scala
run(): Unit
```

`run` 是 [java.lang.Runnable]({{ java.api }}/java/lang/Runnable.html#run()) 抽象的一部分。

### <span id="run-initialization"> 初始化 { #initialization }

`run` 把内部字段 [threadId](#threadId) 初始化为当前线程的标识符（使用 [Thread.getId]({{ java.api }}/java/lang/Thread.html#getId())）。

`run` 把当前执行线程的名称设为 [threadName](#threadName)。

`run` 使用当前的 [MemoryManager](../memory/MemoryManager.md) 和 [taskId](#taskId) 创建一个 [TaskMemoryManager](../memory/TaskMemoryManager.md)。`run` 通过 `SparkEnv` [访问当前的 MemoryManager](../SparkEnv.md#memoryManager)。

`run` 开始统计任务的反序列化时间，并设置当前线程的上下文类加载器。

`run` 创建一个[闭包 Serializer](../serializer/Serializer.md#newInstance)。`run` 通过 `SparkEnv` [访问闭包 Serializer](../SparkEnv.md#closureSerializer)。

`run` 会记录如下 INFO 日志（其中包含 [taskName](#taskName) 和 [taskId](#taskId)）：

```text
Running [taskName] (TID [taskId])
```

`run` 通知 [ExecutorBackend](#execBackend)，[taskId](#taskId) 对应的[任务状态已变为](ExecutorBackend.md#statusUpdate) `RUNNING`。

`run` [计算这个 JVM 进程在垃圾回收上花费的总时间](#computeTotalGcTime)。

`run` 使用给定 [TaskDescription](#taskDescription) 的 [addedFiles](../scheduler/TaskDescription.md#addedFiles) 和 [addedJars](../scheduler/TaskDescription.md#addedJars) [更新依赖](Executor.md#updateDependencies)。

`run` 取出给定 [TaskDescription](#taskDescription) 的 [serializedTask](../scheduler/TaskDescription.md#serializedTask)，并请求闭包 `Serializer` [反序列化该任务](../serializer/SerializerInstance.md#deserialize)。`run` 把反序列化后的任务保存到内部引用 [task](#task) 中。

在非本地环境中，`run` 会先记录如下 DEBUG 日志，然后请求 `MapOutputTrackerWorker` 使用待执行 [Task](#task) 的 [epoch](../scheduler/Task.md#epoch) [更新 epoch](../scheduler/MapOutputTrackerWorker.md#updateEpoch)。`run` 通过 `SparkEnv` [访问 MapOutputTrackerWorker](../SparkEnv.md#mapOutputTracker)。

```text
Task [taskId]'s epoch is [epoch]
```

`run` 请求 `metricsPoller`……FIXME

`run` 把当前时间记录为任务的开始时间（`taskStartTimeNs`）。

`run` 调用 [Task](#task) 的 [run](../scheduler/Task.md#run)，其中 `taskAttemptId` 为 [taskId](#taskId)，`attemptNumber` 取自 `TaskDescription`，`metricsSystem` 为当前的 [MetricsSystem](../metrics/MetricsSystem.md)。

!!! note
    `run` 通过 `SparkEnv` [访问 MetricsSystem](../SparkEnv.md#metricsSystem)。

!!! note
    任务在一个“受监控”的代码块（`try-finally` 块）中运行，这样无论任务最终正常返回计算结果还是抛出异常，任务运行结束后都能检测内存泄漏和锁泄漏。

`run` 创建一个 [Serializer](../serializer/Serializer.md#newInstance)，并请求它[序列化](../serializer/SerializerInstance.md#serialize)任务结果（`valueBytes`）。

!!! note
    `run` 通过 `SparkEnv` [访问 Serializer](../SparkEnv.md#serializer)。

`run` 更新已执行 [Task](#task) 的[指标](../scheduler/Task.md#metrics)。

`run` 更新 [ExecutorSource](#executorSource) 中的指标计数器。

`run` 从已执行的 [Task](#task) 获取[累加器更新](../scheduler/Task.md#collectAccumulatorUpdates)，从 [ExecutorMetricsPoller](#metricsPoller) 获取[指标峰值](ExecutorMetricsPoller.md#getTaskMetricPeaks)。

### <span id="run-serializedResult"> 序列化的任务结果 { #serialized-task-result }

`run` 使用序列化后的任务结果、累加器更新和指标峰值创建一个 [DirectTaskResult](../scheduler/TaskResult.md#DirectTaskResult)，并请求[闭包 Serializer](../serializer/SerializerInstance.md) [序列化它](../serializer/SerializerInstance.md#serialize)。

!!! note
    序列化后的 `DirectTaskResult` 是一个 [java.nio.ByteBuffer]({{ java.api }}/java/nio/ByteBuffer.html)。

`run` 根据序列化任务结果的大小（即字节缓冲区 `serializedDirectResult` 的 *limit*），在 `DirectTaskResult` 和 [IndirectTaskResult](../scheduler/TaskResult.md#IndirectTaskResult) 之间进行选择：

1. 如果大小超过 [spark.driver.maxResultSize](../configuration-properties.md#spark.driver.maxResultSize)，`run` 会记录如下 WARN 日志，并序列化一个带有 [TaskResultBlockId](../storage/BlockId.md#TaskResultBlockId) 的 `IndirectTaskResult`。

    ```text
    Finished [taskName] (TID [taskId]). Result is larger than maxResultSize ([resultSize] > [maxResultSize]), dropping it.
    ```

1. 如果大小超过 [maxDirectResultSize](Executor.md#maxDirectResultSize)，`run` 会创建一个 `TaskResultBlockId`，并请求 `BlockManager` 使用 `MEMORY_AND_DISK_SER` 存储级别[在本地存储任务结果](../storage/BlockManager.md#putBytes)。`run` 会记录如下 INFO 日志，并序列化一个带有该 `TaskResultBlockId` 的 `IndirectTaskResult`。

    ```text
    Finished [taskName] (TID [taskId]). [resultSize] bytes result sent via BlockManager)
    ```

1. 否则，`run` 会记录如下 INFO 日志，并使用之前创建的 `DirectTaskResult`。

    ```text
    Finished [taskName] (TID [taskId]). [resultSize] bytes result sent to driver
    ```

!!! note
    `serializedResult` 要么是 [IndirectTaskResult](../scheduler/TaskResult.md#IndirectTaskResult)（其数据块可能存储在 `BlockManager` 中），要么是 [DirectTaskResult](../scheduler/TaskResult.md#DirectTaskResult)。

### <span id="run-ExecutorSource-succeededTasks"> 递增 succeededTasks 计数器 { #incrementing-succeededtasks-counter }

`run` 请求 [ExecutorSource](#executorSource) 递增计数器 `succeededTasks`。

### <span id="run-setTaskFinishedAndClearInterruptStatus"> 标记任务完成 { #marking-task-finished }

`run` 执行 [setTaskFinishedAndClearInterruptStatus](#setTaskFinishedAndClearInterruptStatus)。

### <span id="run-statusUpdate-FINISHED"> 通知 ExecutorBackend 任务已完成 { #notifying-executorbackend-that-task-finished }

`run` 通知 [ExecutorBackend](#execBackend)，[taskId](#taskId) 对应的任务状态已[变为](ExecutorBackend.md#statusUpdate) `FINISHED`。

!!! note
    `ExecutorBackend` 是在创建 [TaskRunner](#execBackend) 时传入的。

### <span id="run-finally"> 收尾 { #wrapping-up }

最后，无论任务执行成功还是失败，`run` 都会从注册表 [runningTasks](Executor.md#runningTasks) 中移除 [taskId](#taskId)。

如果已经发出过 [onTaskStart](ExecutorMetricsPoller.md#onTaskStart) 通知，`run` 会调用 [ExecutorMetricsPoller](#metricsPoller) 的 [onTaskCompletion](ExecutorMetricsPoller.md#onTaskCompletion)。

### <span id="run-exceptions"> 异常 { #exceptions }

`run` 会处理某些异常。

异常类型 | TaskState | 序列化的 ByteBuffer
---------------|-----------|----------------------
[FetchFailedException](#run-FetchFailedException) | `FAILED` | `TaskFailedReason`
[TaskKilledException](#run-TaskKilledException) | `KILLED` | `TaskKilled`
[InterruptedException](#run-InterruptedException) | `KILLED` | `TaskKilled`
[CommitDeniedException](#run-CommitDeniedException) | `FAILED` | `TaskFailedReason`
[Throwable](#run-Throwable) | `FAILED` | `ExceptionFailure`

#### <span id="run-FetchFailedException"> FetchFailedException { #fetchfailedexception }

运行任务时如果报告了 shuffle:FetchFailedException.md[FetchFailedException]，run 会执行 <<setTaskFinishedAndClearInterruptStatus, setTaskFinishedAndClearInterruptStatus>>。

run shuffle:FetchFailedException.md#toTaskFailedReason[从 `FetchFailedException` 获取 `TaskFailedReason`]，将其序列化，然后 ExecutorBackend.md#statusUpdate[通知 `ExecutorBackend` 任务已失败]（传入 <<taskId, taskId>>、`TaskState.FAILED` 和序列化后的原因）。

NOTE: `ExecutorBackend` 是在<<creating-instance, 创建 TaskRunner>>时指定的。

NOTE: run 使用闭包 serializer:Serializer.md[Serializer] 序列化失败原因。该 `Serializer` 是在 run 运行任务之前创建的。

#### <span id="run-TaskKilledException"> TaskKilledException { #taskkilledexception }

运行任务时如果报告了 `TaskKilledException`，日志中会出现以下 INFO 消息：

```
Executor killed [taskName] (TID [taskId]), reason: [reason]
```

随后 run 执行 <<setTaskFinishedAndClearInterruptStatus, setTaskFinishedAndClearInterruptStatus>>，并 ExecutorBackend.md#statusUpdate[通知 `ExecutorBackend` 任务已被杀死]（传入 <<taskId, taskId>>、`TaskState.KILLED` 和序列化后的 `TaskKilled` 对象）。

#### <span id="run-InterruptedException"> InterruptedException（任务已被杀死） { #span-idrun-interruptedexception-interruptedexception-with-task-killed }

运行任务时如果报告了 `InterruptedException`，并且任务已被杀死，日志中会出现以下 INFO 消息：

```
Executor interrupted and killed [taskName] (TID [taskId]), reason: [killReason]
```

随后 run 执行 <<setTaskFinishedAndClearInterruptStatus, setTaskFinishedAndClearInterruptStatus>>，并 ExecutorBackend.md#statusUpdate[通知 `ExecutorBackend` 任务已被杀死]（传入 <<taskId, taskId>>、`TaskState.KILLED` 和序列化后的 `TaskKilled` 对象）。

NOTE: 这里的 `InterruptedException` 与 <<run-TaskKilledException, TaskKilledException>> 的区别只在于日志中的 INFO 消息。

#### <span id="run-CommitDeniedException"> CommitDeniedException { #commitdeniedexception }

运行任务时如果报告了 `CommitDeniedException`，run 会执行 <<setTaskFinishedAndClearInterruptStatus, setTaskFinishedAndClearInterruptStatus>>，并 ExecutorBackend.md#statusUpdate[通知 `ExecutorBackend` 任务已失败]（传入 <<taskId, taskId>>、`TaskState.FAILED` 和序列化后的 `TaskKilled` 对象）。

NOTE: 这里的 `CommitDeniedException` 与 <<run-FetchFailedException, FetchFailedException>> 的区别只在于发送给 `ExecutorBackend` 的原因。

#### <span id="run-Throwable"> Throwable { #throwable }

run 捕获到 `Throwable` 时，日志中会出现以下 ERROR 消息（后面跟着异常信息）。

```
Exception in [taskName] (TID [taskId])
```

随后 run 会记录以下任务指标（仅当 <<task, Task>> 可用时）：

* TaskMetrics.md#setExecutorRunTime[executorRunTime]
* TaskMetrics.md#setJvmGCTime[jvmGCTime]

随后 run scheduler:Task.md#collectAccumulatorUpdates[收集内部和外部累加器的最新值]（收集时启用 `taskFailed` 标志，表明此次收集针对的是失败的任务）。

否则，当 <<task, Task>> 不可用时，累加器集合为空。

run 将任务的累加器转换为 `AccumulableInfo` 集合，用这些累加器创建一个 `ExceptionFailure`，然后 serializer:Serializer.md#serialize[将它们序列化]。

NOTE: run 使用闭包 serializer:Serializer.md[Serializer] 序列化 `ExceptionFailure`。

CAUTION: FIXME 为什么 run 要创建 `new ExceptionFailure(t, accUpdates).withAccums(accums)`，让累加器在同一个对象中出现两次？

run 执行 <<setTaskFinishedAndClearInterruptStatus, setTaskFinishedAndClearInterruptStatus>>，并 ExecutorBackend.md#statusUpdate[通知 `ExecutorBackend` 任务已失败]（传入 <<taskId, taskId>>、`TaskState.FAILED` 和序列化后的 `ExceptionFailure`）。

如果这是一个致命错误，run 还可能触发 `SparkUncaughtExceptionHandler.uncaughtException(t)`。

NOTE: 这里处理一般 `Throwable` 的情况与其他 `FAILED` 情况（即 <<run-FetchFailedException, FetchFailedException>> 和 <<run-CommitDeniedException, CommitDeniedException>>）的区别只在于：前者发送给 `ExecutorBackend` 的是序列化后的 `ExceptionFailure`，后者发送的是原因。

#### <span id="collectAccumulatorsAndResetStatusOnFailure"> collectAccumulatorsAndResetStatusOnFailure { #collectaccumulatorsandresetstatusonfailure }

```scala
collectAccumulatorsAndResetStatusOnFailure(
  taskStartTimeNs: Long)
```

`collectAccumulatorsAndResetStatusOnFailure`……FIXME

## <span id="kill"> 杀死任务 { #killing-task }

```scala
kill(
  interruptThread: Boolean,
  reason: String): Unit
```

`kill` 将 TaskRunner 标记为 <<killed, 已杀死>>。如果任务可用且尚未 <<finished, 完成>>，则 scheduler:Task.md#kill[杀死该任务]。

NOTE: 杀死任务时，`kill` 会把输入的 `interruptThread` 传给任务本身。

执行时，日志中会出现以下 INFO 消息：

```
Executor is trying to kill [taskName] (TID [taskId]), reason: [reason]
```

NOTE: <<run, run>> 会定期检查 <<killed, killed>> 标志，以停止执行任务。任务被杀死后，最终会停止运行。

## 日志 { #logging }

为 `org.apache.spark.executor.Executor` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.executor.Executor=ALL
```

参见[日志](../spark-logging.md)。

## 内部属性 { #internal-properties }

### <span id="finished"><span id="isFinished"> finished 标志 { #finished-flag }

finished 标志表示 <<taskDescription, 任务>>是否已完成。已完成时为 `true`，否则为 `false`

默认：`false`

调用 TaskRunner 的 <<setTaskFinishedAndClearInterruptStatus, setTaskFinishedAndClearInterruptStatus>> 后设为 `true`

请求 TaskRunner <<kill, 杀死任务>>时使用

### <span id="reasonIfKilled"> reasonIfKilled { #reasonifkilled }

<<kill, 杀死任务>>（并避免 <<run, 执行任务>>）的原因

默认：`(empty)`（`None`）

### <span id="startGCTime"> startGCTime 时间戳 { #startgctime-timestamp }

这个时间戳实际上是 Executor.md#computeTotalGcTime[该 Executor JVM 进程已累计耗费在垃圾回收上的时间]。它在 <<run, 运行任务>>时用作 GC 计时的起点，随后用于在以下情况下计算 *JVM GC 时间指标*：

* 调用 TaskRunner 的 <<collectAccumulatorsAndResetStatusOnFailure, collectAccumulatorsAndResetStatusOnFailure>> 和 <<run, run>> 时

* 调用 `Executor` 的 Executor.md#reportHeartBeat[reportHeartBeat] 时

### <span id="task"> Task { #task }

已完成反序列化、等待执行的 scheduler:Task.md[任务]

以下情况会使用：

* 请求 TaskRunner <<kill, 杀死任务>>或 <<run, 运行任务>>，或者调用其 <<collectAccumulatorsAndResetStatusOnFailure, collectAccumulatorsAndResetStatusOnFailure>> 或 <<hasFetchFailure, hasFetchFailure>> 时

* 调用 `Executor` 的 Executor.md#reportHeartBeat[reportHeartBeat] 时

### <span id="taskName"> 任务名称 { #task-name }

[TaskDescription](#taskDescription) 中的[任务名称](../scheduler/TaskDescription.md#name)，仅用于在 TaskRunner <<run, 运行>>或<<kill, 杀死>>任务时<<logging, 记录日志>>

### <span id="threadId"><span id="getThreadId"> 线程 ID { #thread-id }

当前线程的 ID

默认：`-1`

请求 TaskRunner <<run, 运行任务>>时立即设置，仅在从 `TaskReaper` 获取当前线程的信息（即 *线程转储*）时使用
