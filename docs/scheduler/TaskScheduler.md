# TaskScheduler { #taskscheduler }

`TaskScheduler` 是 <<implementations, Spark 调度器>> 的抽象，这些调度器可以按 <<schedulingMode, 调度策略>> 在 Spark 应用程序中 <<submitTasks, 提交任务以供执行>>。

![TaskScheduler 与 SparkContext](../images/scheduler/sparkstandalone-sparkcontext-taskscheduler-schedulerbackend.png)

NOTE: TaskScheduler 与 scheduler:DAGScheduler.md[DAGScheduler] 紧密协作，后者为 Spark 作业的每个阶段 <<submitTasks, 提交任务集以供执行>>。

TaskScheduler 可以通过 <<executorHeartbeatReceived, executorHeartbeatReceived>> 和 <<executorLost, executorLost>> 这两个拦截器跟踪 Spark 应用程序中可用的 executor：前者报告哪些 executor 处于活跃状态，后者报告哪些 executor 已丢失。

== [[submitTasks]] 提交任务以供执行

[source, scala]
----
submitTasks(
  taskSet: TaskSet): Unit
----

提交给定 scheduler:TaskSet.md[TaskSet] 中的任务以供执行。

请求 DAGScheduler scheduler:DAGScheduler.md#submitMissingTasks[提交阶段中缺失的任务] 时使用。

== [[executorHeartbeatReceived]] 处理 executor 心跳

[source, scala]
----
executorHeartbeatReceived(
  execId: String,
  accumUpdates: Array[(Long, Seq[AccumulatorV2[_, _]])],
  blockManagerId: BlockManagerId): Boolean
----

处理来自 executor 的心跳

如果 `execId` 对应的 executor 由该 TaskScheduler 管理，就返回 `true`。返回 `false` 表示 executor:Executor.md#reportHeartBeat[executor 上的 block manager 应该重新注册]。

请求 HeartbeatReceiver RPC 端点[处理来自 executor 的、带有任务指标的 Heartbeat](../HeartbeatReceiver.md#Heartbeat)时使用。

== [[killTaskAttempt]] 杀死任务

[source, scala]
----
killTaskAttempt(
  taskId: Long,
  interruptThread: Boolean,
  reason: String): Boolean
----

杀死一次任务尝试

请求 DAGScheduler scheduler:DAGScheduler.md#killTaskAttempt[杀死任务] 时使用。

== [[workerRemoved]] workerRemoved 通知

[source, scala]
----
workerRemoved(
  workerId: String,
  host: String,
  message: String): Unit
----

请求 `DriverEndpoint` [处理 RemoveWorker 事件](DriverEndpoint.md#removeWorker)时使用。

== [[contract]] 契约

[cols="30m,70",options="header",width="100%"]
|===
| 方法
| 说明

| applicationAttemptId
a| [[applicationAttemptId]]

[source, scala]
----
applicationAttemptId(): Option[String]
----

Spark 应用程序 *一次执行尝试的唯一标识符*

创建 [SparkContext](../SparkContext.md) 时使用

| cancelTasks
a| [[cancelTasks]]

[source, scala]
----
cancelTasks(
  stageId: Int,
  interruptThread: Boolean): Unit
----

取消给定 Stage.md[阶段] 的所有任务

调用 DAGScheduler 的 DAGScheduler.md#failJobAndIndependentStages[failJobAndIndependentStages] 时使用

| defaultParallelism
a| [[defaultParallelism]]

[source, scala]
----
defaultParallelism(): Int
----

*默认并行度*

从 `SparkContext` 获取[默认并行度](../SparkContext.md#defaultParallelism)时使用

| executorLost
a| [[executorLost]]

[source, scala]
----
executorLost(
  executorId: String,
  reason: ExecutorLossReason): Unit
----

处理 executor 丢失事件

以下情况会使用：

* 调用 `HeartbeatReceiver` RPC 端点的 [expireDeadHosts](../HeartbeatReceiver.md#expireDeadHosts) 时

* 请求 `DriverEndpoint` RPC 端点[移除](DriverEndpoint.md#removeExecutor)（即 _不再跟踪_）以及[禁用](DriverEndpoint.md#disableExecutor)出故障的 executor 时，这里的故障指 executor 丢失或因某种原因被列入黑名单

| killAllTaskAttempts
a| [[killAllTaskAttempts]]

[source, scala]
----
killAllTaskAttempts(
  stageId: Int,
  interruptThread: Boolean,
  reason: String): Unit
----

以下情况会使用：

* 调用 DAGScheduler 的 DAGScheduler.md#handleTaskCompletion[handleTaskCompletion] 时

* 请求 `TaskSchedulerImpl` TaskSchedulerImpl.md#cancelTasks[取消阶段的所有任务] 时

| rootPool
a| [[rootPool]]

[source, scala]
----
rootPool: Pool
----

顶层（根）scheduler:spark-scheduler-Pool.md[可调度池]

以下情况会使用：

* 调用 `TaskSchedulerImpl` 的 scheduler:TaskSchedulerImpl.md#initialize[initialize] 时

* 调用 `SparkContext` 的 SparkContext.md#getAllPools[getAllPools] 和 SparkContext.md#getPoolForName[getPoolForName] 时

* 调用 `TaskSchedulerImpl` 的 scheduler:TaskSchedulerImpl.md#resourceOffers[resourceOffers]、scheduler:TaskSchedulerImpl.md#checkSpeculatableTasks[checkSpeculatableTasks] 和 scheduler:TaskSchedulerImpl.md#removeExecutor[removeExecutor] 时

| schedulingMode
a| [[schedulingMode]]

[source, scala]
----
schedulingMode: SchedulingMode
----

scheduler:spark-scheduler-SchedulingMode.md[调度模式]

以下情况会使用：

* scheduler:TaskSchedulerImpl.md#rootPool[创建] 和 scheduler:TaskSchedulerImpl.md#initialize[初始化] `TaskSchedulerImpl` 时

* 调用 `SparkContext` 的 SparkContext.md#getSchedulingMode[getSchedulingMode] 时

| setDAGScheduler
a| [[setDAGScheduler]]

[source, scala]
----
setDAGScheduler(dagScheduler: DAGScheduler): Unit
----

关联一个 scheduler:DAGScheduler.md[DAGScheduler]

scheduler:DAGScheduler.md#creating-instance[创建] DAGScheduler 时使用

| start
a| [[start]]

[source, scala]
----
start(): Unit
----

启动 TaskScheduler

创建 [SparkContext](../SparkContext.md) 时使用

| stop
a| [[stop]]

[source, scala]
----
stop(): Unit
----

停止 TaskScheduler

调用 DAGScheduler 的 scheduler:DAGScheduler.md#stop[stop] 时使用

|===

## 生命周期 { #lifecycle }

[创建 SparkContext](../SparkContext.md#creating-instance) 的过程中，会针对给定的 master URL 和[部署模式](../tools/spark-submit/index.md#deploy-mode)调用 [SparkContext.createTaskScheduler](../SparkContext.md#createTaskScheduler)，从而创建 `TaskScheduler`。

![TaskScheduler 借助 SchedulerBackend 支持不同的集群](../images/scheduler/taskscheduler-uses-schedulerbackend.png)

在 SparkContext 生命周期的这一时刻，内部的 `_taskScheduler` 指向该 TaskScheduler。随后，SparkContext 会[以阻塞方式向 HeartbeatReceiver RPC 端点发送 `TaskSchedulerIsSet` 消息](../HeartbeatReceiver.md#TaskSchedulerIsSet)，“通告”该 TaskScheduler 已可用。

以阻塞方式发送 `TaskSchedulerIsSet` 消息并收到响应后，立即 <<start, 启动 TaskScheduler>>。

此时会设置 <<applicationId, 应用程序 ID>> 和 <<applicationAttemptId, 应用程序尝试 ID>>。`SparkContext` 用应用程序 ID 设置 Spark 属性 SparkConf.md#spark.app.id[spark.app.id]，并配置 webui:spark-webui-SparkUI.md[SparkUI] 和 storage:BlockManager.md[BlockManager]。

CAUTION: FIXME TaskScheduler 中把应用程序 ID 描述为“associated with the job.”（与作业关联），但我认为应该是“associated with the application”（与应用程序关联），因为一个应用程序可以有多个作业。

就在 SparkContext 完全初始化之前，会调用 <<postStartHook, TaskScheduler.postStartHook>>。

SparkContext.md#stop[停止 SparkContext] 的过程中，内部的 `_taskScheduler` 会被清空，即设为 `null`。

scheduler:DAGScheduler.md#stop[停止 DAGScheduler] 的过程中，会 <<stop, 停止 TaskScheduler>>。

WARNING: FIXME 既然是 SparkContext 启动 TaskScheduler，那不也应该由 SparkContext 停止它吗？为什么现在是这样设计的？

== [[postStartHook]] 启动后初始化

[source, scala]
----
postStartHook(): Unit
----

`postStartHook` 默认什么也不做，但允许 <<implementations, 自定义实现>> 在启动后进行额外的初始化。

以下情况会使用 `postStartHook`：

* 创建 [SparkContext](../SparkContext.md) 时

* 调用 Spark on YARN 的 `YarnClusterScheduler` 的 spark-on-yarn:spark-yarn-yarnclusterscheduler.md#postStartHook[postStartHook] 时

== [[applicationId]][[appId]] Spark 应用程序的唯一标识符

[source, scala]
----
applicationId(): String
----

`applicationId` 是 Spark 应用程序的 *唯一标识符*，默认值为 *spark-application-[currentTimeMillis]*。

创建 [SparkContext](../SparkContext.md) 时会使用 `applicationId`。
