# TaskSchedulerImpl { #taskschedulerimpl }

`TaskSchedulerImpl` 是一种 [TaskScheduler](TaskScheduler.md)，它借助 [SchedulerBackend](#backend) 调度任务，使其在集群管理器上执行。

Spark 应用程序启动时，也就是[创建](../SparkContext.md#creating-instance) `SparkContext` 实例时，会创建 `TaskSchedulerImpl` 以及 [SchedulerBackend](SchedulerBackend.md) 和 [DAGScheduler](DAGScheduler.md)，并随即启动它们。

![TaskSchedulerImpl 与其他服务](../images/scheduler/taskschedulerimpl-sparkcontext-schedulerbackend-dagscheduler.png)

`TaskSchedulerImpl` [根据 executor 资源 offer 生成任务](#resourceOffers)。

`TaskSchedulerImpl` 可以[按主机和端口跟踪机架](#getRackForHost)，不过这只在 Hadoop YARN 集群管理器中使用。

可以通过配置属性 [spark.scheduler.mode](../configuration-properties.md#spark.scheduler.mode) 选择[调度策略](SchedulingMode.md)。

`TaskSchedulerImpl` 借助 [SchedulableBuilder](SchedulableBuilder.md) [提交任务](#submitTasks)。

## 创建实例 { #creating-instance }

创建 `TaskSchedulerImpl` 需要以下参数：

* <span id="sc"> [SparkContext](../SparkContext.md)
* [任务失败的最大次数](#maxTaskFailures)
* <span id="isLocal"> `isLocal` 标志（默认值：`false`）
* <span id="clock"> `Clock`（默认值：`SystemClock`）

创建过程中，`TaskSchedulerImpl` 把 [schedulingMode](TaskScheduler.md#schedulingMode) 设为配置属性 [spark.scheduler.mode](../configuration-properties.md#spark.scheduler.mode) 的值。

!!! note
    `schedulingMode` 是 [TaskScheduler](TaskScheduler.md#schedulingMode) 抽象的一部分。

遇到无法识别的调度模式时，`TaskSchedulerImpl` 会抛出 `SparkException`：

```text
Unrecognized spark.scheduler.mode: [schedulingModeConf]
```

最后，`TaskSchedulerImpl` 创建一个 [TaskResultGetter](TaskResultGetter.md)。

以下情况会创建 `TaskSchedulerImpl`：

* 针对 `local` 和 `spark` master URL 从 `SparkContext` 获取 [TaskScheduler](../SparkContext.md#createTaskScheduler) 时
* 从 `KubernetesClusterManager` 和 `MesosClusterManager` 获取 `TaskScheduler` 时

## 任务失败的最大次数 { #maxTaskFailures }

[创建](#creating-instance) `TaskSchedulerImpl` 时可以传入任务失败的最大次数，否则默认使用配置属性 [spark.task.maxFailures](../configuration-properties.md#spark.task.maxFailures)。

[提交任务](#submitTasks)时，会根据允许的任务失败次数上限[创建 TaskSetManager](#createTaskSetManager)。

## <span id="CPUS_PER_TASK"> spark.task.cpus { #sparktaskcpus }

`TaskSchedulerImpl` 使用配置属性 [spark.task.cpus](../configuration-properties.md#spark.task.cpus) 来……FIXME

## SchedulerBackend { #backend }

```scala
backend: SchedulerBackend
```

调用 `TaskSchedulerImpl` 的 [initialize](#initialize) 时会传入一个 [SchedulerBackend](SchedulerBackend.md)。

`SchedulerBackend` 的生命周期与 `TaskSchedulerImpl` 的生命周期紧密绑定：

* `TaskSchedulerImpl` [启动](#start)时，它也随之[启动](SchedulerBackend.md#start)
* `TaskSchedulerImpl` [停止](#stop)时，它也随之[停止](SchedulerBackend.md#stop)

`TaskSchedulerImpl` 会先[等待 SchedulerBackend 就绪](#waitBackendReady)，再请求它执行以下操作：

* 调用 [submitTasks](#submitTasks)、[statusUpdate](#statusUpdate)、[handleFailedTask](#handleFailedTask)、[checkSpeculatableTasks](#checkSpeculatableTasks) 和 [executorLost](#executorLost) 时，[重新发起资源 offer](SchedulerBackend.md#reviveOffers)

* 调用 [killTaskAttempt](#killTaskAttempt) 和 [killAllTaskAttempts](#killAllTaskAttempts) 时，[杀死任务](SchedulerBackend.md#killTask)

* 获取 [defaultParallelism](#defaultParallelism)、[applicationId](#applicationId) 和 [applicationAttemptId](#applicationAttemptId) 时，分别提供[默认并行度](SchedulerBackend.md#defaultParallelism)、[applicationId](SchedulerBackend.md#applicationId) 和 [applicationAttemptId](SchedulerBackend.md#applicationAttemptId)

## <span id="applicationId"> Spark 应用程序的唯一标识符 { #unique-identifier-of-spark-application }

```scala
applicationId(): String
```

`applicationId` 是 [TaskScheduler](TaskScheduler.md#applicationId) 抽象的一部分。

`applicationId` 只是从 [SchedulerBackend](#backend) 获取 [applicationId](SchedulerBackend.md#applicationId)。

## <span id="cancelTasks"> 取消阶段的所有任务 { #cancelling-all-tasks-of-stage }

```scala
cancelTasks(
  stageId: Int,
  interruptThread: Boolean): Unit
```

`cancelTasks` 是 [TaskScheduler](TaskScheduler.md#cancelTasks) 抽象的一部分。

`cancelTasks` 取消阶段 `stageId` 中所有已提交执行的任务。

以下情况会使用 `cancelTasks`：

* 调用 `DAGScheduler` 的 [failJobAndIndependentStages](DAGScheduler.md#failJobAndIndependentStages) 时

## <span id="handleSuccessfulTask"> handleSuccessfulTask { #handlesuccessfultask }

```scala
handleSuccessfulTask(
  taskSetManager: TaskSetManager,
  tid: Long,
  taskResult: DirectTaskResult[_]): Unit
```

`handleSuccessfulTask` 调用给定 [TaskSetManager](TaskSetManager.md) 的 [handleSuccessfulTask](TaskSetManager.md#handleSuccessfulTask)，并传入 `tid` 和 `taskResult`。

以下情况会使用 `handleSuccessfulTask`：

* 调用 `TaskResultGetter` 的 [enqueueSuccessfulTask](TaskResultGetter.md#enqueueSuccessfulTask) 时

## <span id="handleTaskGettingResult"> handleTaskGettingResult { #handletaskgettingresult }

```scala
handleTaskGettingResult(
  taskSetManager: TaskSetManager,
  tid: Long): Unit
```

`handleTaskGettingResult` 调用给定 [TaskSetManager](TaskSetManager.md) 的 [handleTaskGettingResult](#handleTaskGettingResult)。

以下情况会使用 `handleTaskGettingResult`：

* 调用 `TaskResultGetter` 的 [enqueueSuccessfulTask](TaskResultGetter.md#enqueueSuccessfulTask) 时

## <span id="initialize"> 初始化 { #initializing }

```scala
initialize(
  backend: SchedulerBackend): Unit
```

`initialize` 用给定的 [SchedulerBackend](SchedulerBackend.md) 初始化 `TaskSchedulerImpl`。

![TaskSchedulerImpl 初始化](../images/scheduler/TaskSchedulerImpl-initialize.png)

`initialize` 保存给定的 [SchedulerBackend](#backend)。

然后，`initialize` 把 <<rootPool, 可调度的 `Pool`>> 设为一个名称为空的 Pool.md[Pool]，传入 <<schedulingMode, SchedulingMode>>，并把 `initMinShare` 和 `initWeight` 设为 `0`。

NOTE: <<schedulingMode, schedulingMode>> 和 <<rootPool, rootPool>> 是 scheduler:TaskScheduler.md#contract[TaskScheduler 契约] 的一部分。

`initialize` 根据 <<schedulingMode, SchedulingMode>> 设置 <<schedulableBuilder, SchedulableBuilder>>：

* `FIFO` 调度模式使用 FIFOSchedulableBuilder.md[FIFOSchedulableBuilder]
* `FAIR` 调度模式使用 FairSchedulableBuilder.md[FairSchedulableBuilder]

`initialize` SchedulableBuilder.md#buildPools[请求 `SchedulableBuilder` 构建池]。

CAUTION: FIXME 为什么 `rootPool` 和 `schedulableBuilder` 到这时才创建？创建它们需要哪些在创建 TaskSchedulerImpl 时尚不可用的条件？

NOTE: SparkContext.md#createTaskScheduler[创建 SparkContext 并由它创建 SchedulerBackend 和 `TaskScheduler`] 的过程中会调用 `initialize`。

## <span id="start"> 启动 TaskSchedulerImpl { #starting-taskschedulerimpl }

```scala
start(): Unit
```

`start` 启动 [SchedulerBackend](#backend) 和 执行器服务 [task-scheduler-speculation](#task-scheduler-speculation)。

![在 Spark Standalone 中启动 TaskSchedulerImpl](../images/scheduler/taskschedulerimpl-start-standalone.png)

## <span id="statusUpdate"> 处理任务状态更新 { #handling-task-status-update }

```scala
statusUpdate(
  tid: Long,
  state: TaskState,
  serializedData: ByteBuffer): Unit
```

`statusUpdate` 在 <<taskIdToTaskSetManager, taskIdToTaskSetManager>> 中查找输入的任务 ID `tid` 对应的 [TaskSetManager](TaskSetManager.md)。

当 `state` 为 `LOST` 时，`statusUpdate`……FIXME

NOTE: 只有已弃用的 Mesos 细粒度调度模式才会使用 `TaskState.LOST`。

当 `state` 是某种 scheduler:Task.md#states[结束状态]，即 `FINISHED`、`FAILED`、`KILLED` 或 `LOST` 时，`statusUpdate` 对输入的 `tid` 执行 <<cleanupTaskState, cleanupTaskState>>。

`statusUpdate` scheduler:TaskSetManager.md#removeRunningTask[请求 `TaskSetManager` 从运行中的任务里注销 `tid`]。

如果任务 `tid` 的状态为 `FINISHED`，`statusUpdate` 请求 <<taskResultGetter, TaskResultGetter>> scheduler:TaskResultGetter.md#enqueueSuccessfulTask[调度一个异步任务来反序列化任务结果，并将结果通知 TaskSchedulerImpl]；如果任务 `tid` 处于其他结束状态，即 `FAILED`、`KILLED`、`LOST`，则请求它 scheduler:TaskResultGetter.md#enqueueFailedTask[调度一个异步任务来反序列化 `TaskFailedReason`，并将结果通知 TaskSchedulerImpl]。

如果任务处于 `LOST` 状态，`statusUpdate` 会以 `SlaveLost` 和原因 `Task [tid] was lost, so marking the executor as lost as well.` scheduler:DAGScheduler.md#executorLost[通知 `DAGScheduler` 该 executor 已丢失]，并 scheduler:SchedulerBackend.md#reviveOffers[请求 SchedulerBackend 重新发起资源 offer]。

如果在注册表 <<taskIdToTaskSetManager, taskIdToTaskSetManager>> 中找不到 `tid` 对应的 `TaskSetManager`，日志中会出现如下 ERROR 日志：

```text
Ignoring update with state [state] for TID [tid] because its task set is gone (this is likely the result of receiving duplicate task finished status updates)
```

`statusUpdate` 会捕获所有异常，并记录如下 ERROR 日志：

```text
Exception in statusUpdate
```

CAUTION: FIXME 补一张调度后端调用 `TaskSchedulerImpl.statusUpdate` 的图。

以下情况会使用 `statusUpdate`：

* 请求 [CoarseGrainedSchedulerBackend](CoarseGrainedSchedulerBackend.md) 的 `DriverEndpoint` [处理 StatusUpdate 消息](DriverEndpoint.md#StatusUpdate)时

* 请求 `LocalEndpoint` [处理 StatusUpdate 消息](../local/LocalEndpoint.md#StatusUpdate)时

## <span id="speculationScheduler"><span id="task-scheduler-speculation"> 定时 执行器服务 task-scheduler-speculation { #task-scheduler-speculation-scheduled-executor-service }

`speculationScheduler` 是一个名为 **task-scheduler-speculation** 的 [java.util.concurrent.ScheduledExecutorService]({{ java.api }}/java/util/concurrent/ScheduledExecutorService.html)，用于[任务推测执行](../speculative-execution-of-tasks.md)。

在非本地运行模式下，如果启用了 [spark.speculation](../configuration-properties.md#spark.speculation)，调用 `TaskSchedulerImpl` 的 [start](#start) 时会用 `speculationScheduler` 调度 [checkSpeculatableTasks](#checkSpeculatableTasks)，使其每隔 [spark.speculation.interval](../configuration-properties.md#spark.speculation.interval) 执行一次。

调用 `TaskSchedulerImpl` 的 [stop](#stop) 时会关闭 `speculationScheduler`。

## <span id="checkSpeculatableTasks"> 检查是否有可进行推测执行的任务 { #checking-for-speculatable-tasks }

```scala
checkSpeculatableTasks(): Unit
```

`checkSpeculatableTasks` 请求 `rootPool` 检查运行时间超过 `100` ms 的任务中是否有可进行推测执行的任务；如果有，就 scheduler:SchedulerBackend.md#reviveOffers[请求 SchedulerBackend 重新发起资源 offer]。

NOTE: `checkSpeculatableTasks` 作为 speculative-execution-of-tasks.md[] 的一部分周期性执行。

## <span id="removeExecutor"> 移除 executor 后的清理 { #cleaning-up-after-removing-executor }

```scala
removeExecutor(
  executorId: String,
  reason: ExecutorLossReason): Unit
```

`removeExecutor` 从以下 <<internal-registries, 内部注册表>> 中移除 executor `executorId`：<<executorIdToTaskCount, executorIdToTaskCount>>、`executorIdToHost`、`executorsByHost` 和 `hostsByRack`。如果受影响的主机和机架分别是 `executorsByHost` 和 `hostsByRack` 中的最后一项，也会把它们从注册表中移除。

如果 `reason` 不是 `LossReasonPending`，`removeExecutor` 就会从注册表 `executorIdToHost` 中移除该 executor，并 Schedulable.md#executorLost[通知各个 TaskSetManager]。

NOTE: 内部方法 `removeExecutor` 在 <<statusUpdate, statusUpdate>> 和 scheduler:TaskScheduler.md#executorLost[executorLost] 中被调用。

## <span id="postStartHook"> SparkContext 初始化即将完成时的处理 { #handling-nearly-completed-sparkcontext-initialization }

```scala
postStartHook(): Unit
```

`postStartHook` 是 [TaskScheduler](TaskScheduler.md#postStartHook) 抽象的一部分。

`postStartHook` [等待调度后端就绪](#waitBackendReady)。

### <span id="waitBackendReady"> 等待 SchedulerBackend 就绪 { #waiting-until-schedulerbackend-is-ready }

```scala
waitBackendReady(): Unit
```

`waitBackendReady` 等待 [SchedulerBackend](#backend) [就绪](SchedulerBackend.md#isReady)。如果已就绪，`waitBackendReady` 立即返回；否则，`waitBackendReady` 每隔 `100` 毫秒（硬编码）检查一次，直到调度后端就绪或 <<sc, SparkContext>> SparkContext.md#stopped[停止]。

!!! note
    `SchedulerBackend` 默认处于[就绪](SchedulerBackend.md#isReady)状态。

如果等待期间 `SparkContext` 恰好停止，`waitBackendReady` 会抛出 `IllegalStateException`：

```text
Spark context stopped while waiting for backend
```

## <span id="stop"> 停止 TaskSchedulerImpl { #stopping-taskschedulerimpl }

```scala
stop(): Unit
```

`stop` 停止所有内部服务，即 <<task-scheduler-speculation, 执行器服务 `task-scheduler-speculation`>>、scheduler:SchedulerBackend.md[SchedulerBackend]、scheduler:TaskResultGetter.md[TaskResultGetter] 以及定时器 <<starvationTimer, starvationTimer>>。

## <span id="defaultParallelism"> 默认并行度 { #default-level-of-parallelism }

```scala
defaultParallelism(): Int
```

`defaultParallelism` 是 [TaskScheduler](TaskScheduler.md#defaultParallelism) 抽象的一部分。

`defaultParallelism` 从 [SchedulerBackend](#backend) 获取[默认并行度](SchedulerBackend.md#defaultParallelism)。

!!! note
    **默认并行度** 是确定作业规模的提示值。在没有显式指定分区数时，`SparkContext` 用它来[创建分区数合适的 RDD](../SparkContext.md#defaultParallelism)。

## <span id="submitTasks"> 提交 TaskSet 中的任务以供执行 { #submitting-tasks-of-taskset-for-execution }

```scala
submitTasks(
  taskSet: TaskSet): Unit
```

`submitTasks` 是 [TaskScheduler](TaskScheduler.md#submitTasks) 抽象的一部分。

本质上，`submitTasks` 为给定的 [TaskSet](TaskSet.md) 注册一个新的 [TaskSetManager](TaskSetManager.md)，并请求 [SchedulerBackend](#backend) [处理来自调度系统的资源分配 offer](SchedulerBackend.md#reviveOffers)。

![TaskSchedulerImpl.submitTasks](../images/scheduler/taskschedulerImpl-submitTasks.png)

在内部，`submitTasks` 会记录如下 INFO 日志：

```text
Adding task set [id] with [length] tasks
```

然后，`submitTasks` 针对给定的 TaskSet.md[TaskSet] 和 <<maxTaskFailures, 可接受的任务失败次数>> <<createTaskSetManager, 创建一个 TaskSetManager>>。

`submitTasks` 按 TaskSet.md[TaskSet] 的 TaskSet.md#stageId[阶段] ID 和 TaskSet.md#stageAttemptId[阶段尝试] ID，把该 `TaskSetManager` 注册（即 _添加_）到内部注册表 <<taskSetsByStageIdAndAttempt, taskSetsByStageIdAndAttempt>> 中。

NOTE: 内部注册表 <<taskSetsByStageIdAndAttempt, taskSetsByStageIdAndAttempt>> 按阶段和阶段尝试跟踪代表 TaskSet.md[TaskSet] 的 TaskSetManager.md[TaskSetManager]。换句话说，一个阶段可能对应多个 `TaskSetManagers`，每个代表一次独立的阶段尝试。

NOTE: 不仅任务可以重试（参见 <<maxTaskFailures, 可接受的任务失败次数>>），单个阶段也可以重试。

`submitTasks` 确保该阶段的所有 TaskSetManager 中恰好只有一个活跃的 `TaskSetManager`，这些 TaskSetManager 各自对应不同的 `TaskSet`。否则，`submitTasks` 会抛出 `IllegalStateException`：

```text
more than one active taskSet for stage [stage]: [TaskSet ids]
```

NOTE: `TaskSetManager` 不是 *僵尸* 时即视为 *活跃*。

`submitTasks` 请求 <<schedulableBuilder, SchedulableBuilder>> SchedulableBuilder.md#addTaskSetManager[把 TaskSetManager 添加到可调度池]。

NOTE: TaskScheduler.md#rootPool[可调度池] 可以是单个扁平的链式队列，用于 FIFOSchedulableBuilder.md[FIFO 调度模式]；也可以是由 `Schedulables` 池构成的层次结构，用于 FairSchedulableBuilder.md[FAIR 调度模式]。

在 <<isLocal, 非本地环境>> 中，`submitTasks` 会 <<submitTasks-starvationTimer, 调度一个饥饿检测任务>>，确保请求的资源，即 CPU 和内存，已分配给 Spark 应用程序。这只在 Spark 应用程序首次启动时进行，由 <<hasReceivedTask, hasReceivedTask>> 标志判断。

NOTE: 仅在集群模式下（TaskSchedulerImpl 的 `isLocal` 为 `false`）首次提交任务时（<<hasReceivedTask, hasReceivedTask>> 标志为 `false`），才会安排 `starvationTimer` 在经过 configuration-properties.md#spark.starvation.timeout[spark.starvation.timeout] 指定的时间后执行，以确认集群管理器已分配请求的资源，即 CPU 和内存。

NOTE: 首个 configuration-properties.md#spark.starvation.timeout[spark.starvation.timeout] 超时周期结束后，内部标志 <<hasReceivedTask, hasReceivedTask>> 的值为 `true`。

最后，`submitTasks` 调用 <<backend, SchedulerBackend>> 的 scheduler:SchedulerBackend.md#reviveOffers[reviveOffers]。

TIP: 在调试器中可以使用 `dag-scheduler-event-loop` 线程单步跟踪代码。

### <span id="submitTasks-starvationTimer"> 调度饥饿检测任务 { #scheduling-starvation-task }

每当饥饿检测定时器线程执行且 `hasLaunchedTask` 标志为 `false` 时，都会记录如下 WARN 日志：

```text
Initial job has not accepted any resources; check your cluster UI to ensure that workers are registered and have sufficient resources
```

否则，当 `hasLaunchedTask` 标志为 `true` 时，定时器线程会取消自身。

### 创建 TaskSetManager { #createTaskSetManager }

```scala
createTaskSetManager(
  taskSet: TaskSet,
  maxTaskFailures: Int): TaskSetManager
```

`createTaskSetManager` 用当前 `TaskSchedulerImpl`、给定的 [TaskSet](TaskSet.md) 和 `maxTaskFailures` 创建一个 [TaskSetManager](TaskSetManager.md)。

---

以下情况会使用 `createTaskSetManager`：

* 请求 `TaskSchedulerImpl` [提交 TaskSet](#submitTasks)时

## <span id="handleFailedTask"> 通知 TaskSetManager 任务失败 { #notifying-tasksetmanager-that-task-failed }

```scala
handleFailedTask(
  taskSetManager: TaskSetManager,
  tid: Long,
  taskState: TaskState,
  reason: TaskFailedReason): Unit
```

`handleFailedTask` scheduler:TaskSetManager.md#handleFailedTask[通知 `taskSetManager` 任务 `tid` 已失败]；只有当 scheduler:TaskSetManager.md#zombie-state[`taskSetManager` 不处于僵尸状态] 且 `tid` 不处于 `KILLED` 状态时，才会 scheduler:SchedulerBackend.md#reviveOffers[请求 SchedulerBackend 重新发起资源 offer]。

NOTE: scheduler:TaskResultGetter.md#enqueueSuccessfulTask[`TaskResultGetter` 为失败的任务反序列化 `TaskFailedReason`] 时会调用 `handleFailedTask`。

## <span id="taskSetFinished"> taskSetFinished { #tasksetfinished }

```scala
taskSetFinished(
  manager: TaskSetManager): Unit
```

`taskSetFinished` 在注册表 <<taskSetsByStageIdAndAttempt, taskSetsByStageIdAndAttempt>> 中按阶段 ID 查找所有 scheduler:TaskSet.md[TaskSet]，并从中移除该阶段尝试；如果没有注册其他尝试，还可能把整条阶段记录从注册表 `taskSetsByStageIdAndAttempt` 中彻底移除。

![所有任务完成时调用 TaskSchedulerImpl.taskSetFinished](../images/scheduler/taskschedulerimpl-tasksetmanager-tasksetfinished.png)

然后，`taskSetFinished` [从父级的可调度池中移除 `manager`](Pool.md#removeSchedulable)。

日志中会出现如下 INFO 日志：

```text
Removed TaskSet [id], whose tasks have all completed, from pool [name]
```

以下情况会使用 `taskSetFinished`：

* 调用 `TaskSetManager` 的 [maybeFinishTaskSet](TaskSetManager.md#maybeFinishTaskSet) 时

## <span id="executorAdded"> 通知 DAGScheduler 有新的 executor { #notifying-dagscheduler-about-new-executor }

```scala
executorAdded(
  execId: String,
  host: String)
```

`executorAdded` 只是 DAGScheduler.md#executorAdded[通知 `DAGScheduler` 新增了一个 executor]。

NOTE: `executorAdded` 使用的是调用 <<setDAGScheduler, setDAGScheduler>> 时传入的 <<dagScheduler, DAGScheduler>>。

## 为可用的 executor 资源 offer 创建 TaskDescription { #resourceOffers }

```scala
resourceOffers(
  offers: Seq[WorkerOffer]): Seq[Seq[TaskDescription]]
```

`resourceOffers` 接收资源 `offers`，并根据可用资源生成一组以 [TaskDescription](TaskDescription.md) 表示的待启动任务。

!!! note
    `WorkerOffer` 表示一个资源 offer，其中包含 executor 上可以使用的空闲 CPU 核。

![处理 executor 资源 offer](../images/scheduler/taskscheduler-resourceOffers.png)

---

在内部，`resourceOffers` 首先根据输入的 `offers` 更新查找表 <<hostToExecutors, hostToExecutors>> 和 <<executorIdToHost, executorIdToHost>>，记录新的主机和 executor。

对于新的 executor，即不在 <<executorIdToRunningTaskIds, executorIdToRunningTaskIds>> 中的 executor，`resourceOffers` 会 <<executorAdded, 通知 `DAGScheduler` 新增了一个 executor>>。

NOTE: TaskSchedulerImpl 借助 `resourceOffers` 跟踪活跃的 executor。

CAUTION: FIXME 补一张 TaskSchedulerImpl 调用 DAGScheduler 的 `executorAdded` 的图。

`resourceOffers` 调用 `BlacklistTracker` 的 `applyBlacklistTimeout`，并过滤掉来自已列入黑名单的节点和 executor 的 offer。

NOTE: `resourceOffers` 使用的是 <<creating-instance, 创建 TaskSchedulerImpl>> 时传入的可选 <<blacklistTrackerOpt, BlacklistTracker>>。

CAUTION: FIXME 展开介绍黑名单机制

然后，`resourceOffers` 随机打乱 offer，以便把任务均匀分布到各个 executor 上，避免某些 executor 负载过重，并初始化局部数据结构 `tasks` 和 `availableCpus`，如下图所示。

![resourceOffers 在 5 个 WorkerOffer（空闲核数分别为 4、2、0、3、2）下的内部结构](../images/scheduler/TaskSchedulerImpl-resourceOffers-internal-structures.png)

`resourceOffers` 从 scheduler:TaskScheduler.md#rootPool[顶层可调度池] 中 Pool.md#getSortedTaskSetQueue[按调度顺序取出 `TaskSets`]。

![TaskSchedulerImpl 从根池获取 TaskSet（由 TaskSetManager 表示）](../images/scheduler/TaskSchedulerImpl-resourceOffers-rootPool-getSortedTaskSetQueue.png)

!!! note
    `rootPool` 在 <<initialize, 初始化 TaskSchedulerImpl>> 时配置。

    `rootPool` 是 scheduler:TaskScheduler.md#rootPool[TaskScheduler 契约] 的一部分，完全由 scheduler:SchedulableBuilder.md[SchedulableBuilder] 管理，即 scheduler:FIFOSchedulableBuilder.md[FIFOSchedulableBuilder] 和 scheduler:FairSchedulableBuilder.md[FairSchedulableBuilder]，它们负责 scheduler:SchedulableBuilder.md#addTaskSetManager[把 TaskSetManager 注册到根池]。

    scheduler:TaskSetManager.md[TaskSetManager] 管理单个 scheduler:TaskSet.md[TaskSet] 中任务的执行，一个 TaskSet 代表一个 scheduler:Stage.md[Stage]。

对于按调度顺序排列的每个 `TaskSetManager`，日志中会出现如下 DEBUG 日志：

```text
parentName: [name], name: [name], runningTasks: [count]
```

只有在新增了 executor 时，`resourceOffers` 才会 scheduler:TaskSetManager.md#executorAdded[把这一变化通知每个 `TaskSetManager`]，以便重新计算本地性偏好。

然后，`resourceOffers` 按调度顺序取出每个 `TaskSetManager`，并依据 scheduler:TaskSetManager.md#computeValidLocalityLevels[TaskSetManager 的有效本地性级别]，按本地性级别由高到低，依次向其提供各节点的资源 offer。

NOTE: `TaskSetManager` 会 scheduler:TaskSetManager.md#computeValidLocalityLevels[计算它所管理任务的本地性级别]。

对于每个 `TaskSetManager`，`resourceOffers` 会逐一处理该 ``TaskSetManager`` 的各个有效本地性级别：只要 `TaskSetManager` 能在该本地性级别下启动任务，就持续尝试 <<resourceOfferSingleTaskSet, 查找要调度到 executor 上的任务>>。

如果 `resourceOffers` 没能向某个 `TaskSetManager` 提供资源，使其无法启动任何任务，`resourceOffers` 会 scheduler:TaskSetManager.md#abortIfCompletelyBlacklisted[请求该 `TaskSetManager` 在 `TaskSet` 完全被列入黑名单时中止该任务集]。

当 `resourceOffers` 成功启动了任务时，内部标志 <<hasLaunchedTask, hasLaunchedTask>> 被启用，其含义正如名字所示：_“有 executor，并且我成功启动了任务”_。

---

以下情况会使用 `resourceOffers`：

* 通过 RPC 端点 [DriverEndpoint](DriverEndpoint.md) 请求 `CoarseGrainedSchedulerBackend` [发起 executor 资源 offer](DriverEndpoint.md#makeOffers)时
* 请求 `LocalEndpoint` [重新发起资源 offer](../local/LocalEndpoint.md#reviveOffers)时

### <span id="maybeInitBarrierCoordinator"> maybeInitBarrierCoordinator { #maybeinitbarriercoordinator }

```scala
maybeInitBarrierCoordinator(): Unit
```

除非已经注册了 [BarrierCoordinator](#barrierCoordinator)，否则 `maybeInitBarrierCoordinator` 会创建一个 [BarrierCoordinator](../barrier-execution-mode/BarrierCoordinator.md)，并以 **barrierSync** 这个名称注册它。

最后，`maybeInitBarrierCoordinator` 会记录如下 INFO 日志：

```text
Registered BarrierCoordinator endpoint
```

## 从 TaskSetManager 中查找要调度到 executor 上的任务 { #resourceOfferSingleTaskSet }

```scala
resourceOfferSingleTaskSet(
  taskSet: TaskSetManager,
  maxLocality: TaskLocality,
  shuffledOffers: Seq[WorkerOffer],
  availableCpus: Array[Int],
  availableResources: Array[Map[String, Buffer[String]]],
  tasks: IndexedSeq[ArrayBuffer[TaskDescription]]): (Boolean, Option[TaskLocality])
```

`resourceOfferSingleTaskSet` 依次取出输入 `shuffledOffers` 中的每个 `WorkerOffer`；只有当可用 CPU 核数，即输入 `availableCpus` 中的值，不少于 configuration-properties.md#spark.task.cpus[spark.task.cpus] 时，才以 executor、主机和输入的 `maxLocality` 为参数，scheduler:TaskSetManager.md#resourceOffer[请求 `TaskSetManager`，即输入的 `taskSet`，根据该资源 offer 查找要执行的 `Task`]。

`resourceOfferSingleTaskSet` 把任务添加到输入的 `tasks` 集合中。

`resourceOfferSingleTaskSet` 把任务 ID 和 `TaskSetManager` 记录到 _一些_ 注册表中。

`resourceOfferSingleTaskSet` 将输入的 `availableCpus` 中与该 `WorkerOffer` 对应的可用 CPU 核数减去 configuration-properties.md#spark.task.cpus[spark.task.cpus] 的值。

`resourceOfferSingleTaskSet` 返回是否启动了任务。

!!! note
    `resourceOfferSingleTaskSet` 断言输入 `availableCpus` 中每个 `WorkerOffer` 的可用 CPU 核数不小于 `0`。

---

如果出现 `TaskNotSerializableException`，`resourceOfferSingleTaskSet` 会记录如下 ERROR 日志：

```text
Resource offer failed, task set [name] was not serializable
```

---

以下情况会使用 `resourceOfferSingleTaskSet`：

* 调用 `TaskSchedulerImpl` 的 [resourceOffers](#resourceOffers) 时

## 任务本地性偏好 { #TaskLocality }

`TaskLocality` 表示任务本地性偏好，取值为以下之一，按本地性从高到低排列：

1. `PROCESS_LOCAL`
1. `NODE_LOCAL`
1. `NO_PREF`
1. `RACK_LOCAL`
1. `ANY`

## <span id="WorkerOffer"> WorkerOffer：executor 上的空闲 CPU 核 { #workeroffer-free-cpu-cores-on-executor }

```scala
WorkerOffer(
  executorId: String,
  host: String,
  cores: Int)
```

`WorkerOffer` 表示一个资源 offer，包含主机 `host` 上 executor `executorId` 的可用空闲 CPU 核数 `cores`。

## <span id="workerRemoved"> workerRemoved { #workerremoved }

```scala
workerRemoved(
  workerId: String,
  host: String,
  message: String): Unit
```

`workerRemoved` 是 [TaskScheduler](TaskScheduler.md#workerRemoved) 抽象的一部分。

`workerRemoved` 会记录如下 INFO 日志：

```text
Handle removed worker [workerId]: [message]
```

最后，`workerRemoved` 调用 [DAGScheduler](#dagScheduler) 的 [workerRemoved](DAGScheduler.md#workerRemoved)。

## calculateAvailableSlots { #calculateAvailableSlots }

```scala
calculateAvailableSlots(
  scheduler: TaskSchedulerImpl,
  conf: SparkConf,
  rpId: Int,
  availableRPIds: Array[Int],
  availableCpus: Array[Int],
  availableResources: Array[Map[String, Int]]): Int
```

`calculateAvailableSlots`……FIXME

---

以下情况会使用 `calculateAvailableSlots`：

* 从 `TaskSchedulerImpl` 获取[给定 executor 资源 offer 对应的 TaskDescription](#resourceOffers) 时
* 从 `CoarseGrainedSchedulerBackend` 获取[最大并发任务数](CoarseGrainedSchedulerBackend.md#maxNumConcurrentTasks)时

## 日志 { #logging }

为 `org.apache.spark.scheduler.TaskSchedulerImpl` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j2.properties` 中添加以下内容：

```text
logger.TaskSchedulerImpl.name = org.apache.spark.scheduler.TaskSchedulerImpl
logger.TaskSchedulerImpl.level = all
```

参见[日志](../spark-logging.md)。

<!---
## Internal Properties

[cols="30m,70",options="header",width="100%"]
|===
| Name
| Description

| executorIdToHost
a| [[executorIdToHost]] Lookup table of hosts per executor.

Used when...FIXME

| executorIdToRunningTaskIds
a| [[executorIdToRunningTaskIds]] Lookup table of running tasks per executor.

Used when...FIXME

| executorIdToTaskCount
a| [[executorIdToTaskCount]] Lookup table of the number of running tasks by executor:Executor.md[].

| executorsByHost
a| [[executorsByHost]] Collection of executor:Executor.md[executors] per host

| hostToExecutors
a| [[hostToExecutors]] Lookup table of executors per hosts in a cluster.

Used when...FIXME

| hostsByRack
a| [[hostsByRack]] Lookup table of hosts per rack.

Used when...FIXME

| nextTaskId
a| [[nextTaskId]] The next scheduler:Task.md[task] id counting from `0`.

Used when TaskSchedulerImpl...

| rootPool
a| [[rootPool]] Pool.md[Schedulable pool]

Used when TaskSchedulerImpl...

| schedulableBuilder
a| [[schedulableBuilder]] <<SchedulableBuilder.md#, SchedulableBuilder>>

Created when TaskSchedulerImpl is requested to <<initialize, initialize>> and can be one of two available builders:

* FIFOSchedulableBuilder.md[FIFOSchedulableBuilder] when scheduling policy is FIFO (which is the default scheduling policy).

* FairSchedulableBuilder.md[FairSchedulableBuilder] for FAIR scheduling policy.

NOTE: Use configuration-properties.md#spark.scheduler.mode[spark.scheduler.mode] configuration property to select the scheduling policy.

| schedulingMode
a| [[schedulingMode]] SchedulingMode.md[SchedulingMode]

Used when TaskSchedulerImpl...

| taskSetsByStageIdAndAttempt
a| [[taskSetsByStageIdAndAttempt]] Lookup table of scheduler:TaskSet.md[TaskSet] by stage and attempt ids.

| taskIdToExecutorId
a| [[taskIdToExecutorId]] Lookup table of executor:Executor.md[] by task id.

| taskIdToTaskSetManager
a| [[taskIdToTaskSetManager]] Registry of active scheduler:TaskSetManager.md[TaskSetManagers] per task id.

|===
-->
