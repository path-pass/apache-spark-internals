# TaskScheduler { #taskscheduler }

`TaskScheduler` 是 Spark 调度器的抽象，这些调度器可以按[调度策略](#schedulingMode)在 Spark 应用程序中[提交任务以供执行](#submitTasks)。

![TaskScheduler 与 SparkContext](../images/scheduler/sparkstandalone-sparkcontext-taskscheduler-schedulerbackend.png)

!!! note

    TaskScheduler 与 [DAGScheduler](DAGScheduler.md) 紧密协作，后者为 Spark 作业的每个阶段[提交任务集以供执行](#submitTasks)。

TaskScheduler 可以通过 [executorHeartbeatReceived](#executorHeartbeatReceived) 和 [executorLost](#executorLost) 这两个拦截器跟踪 Spark 应用程序中可用的 executor：前者报告哪些 executor 处于活跃状态，后者报告哪些 executor 已丢失。

## 提交任务以供执行 { #submitTasks }

```scala
submitTasks(
  taskSet: TaskSet): Unit
```

提交给定 [TaskSet](TaskSet.md) 中的任务以供执行。

请求 DAGScheduler [提交阶段中缺失的任务](DAGScheduler.md#submitMissingTasks)时使用。

## 处理 executor 心跳 { #executorHeartbeatReceived }

```scala
executorHeartbeatReceived(
  execId: String,
  accumUpdates: Array[(Long, Seq[AccumulatorV2[_, _]])],
  blockManagerId: BlockManagerId): Boolean
```

处理来自 executor 的心跳

如果 `execId` 对应的 executor 由该 TaskScheduler 管理，就返回 `true`。返回 `false` 表示 [executor 上的 block manager 应该重新注册](../executor/Executor.md#reportHeartBeat)。

请求 HeartbeatReceiver RPC 端点[处理来自 executor 的、带有任务指标的 Heartbeat](../HeartbeatReceiver.md#Heartbeat)时使用。

## 杀死任务 { #killTaskAttempt }

```scala
killTaskAttempt(
  taskId: Long,
  interruptThread: Boolean,
  reason: String): Boolean
```

杀死一次任务尝试

请求 DAGScheduler [杀死任务](DAGScheduler.md#killTaskAttempt)时使用。

## workerRemoved 通知 { #workerRemoved }

```scala
workerRemoved(
  workerId: String,
  host: String,
  message: String): Unit
```

请求 `DriverEndpoint` [处理 RemoveWorker 事件](DriverEndpoint.md#removeWorker)时使用。

## 契约 { #contract }

<table markdown="1">
<tr markdown="1">
<th markdown="span">方法</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

applicationAttemptId

</td>
<td markdown="block">

<span id="applicationAttemptId"></span>

```scala
applicationAttemptId(): Option[String]
```

Spark 应用程序 *一次执行尝试的唯一标识符*

创建 [SparkContext](../SparkContext.md) 时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

cancelTasks

</td>
<td markdown="block">

<span id="cancelTasks"></span>

```scala
cancelTasks(
  stageId: Int,
  interruptThread: Boolean): Unit
```

取消给定[阶段](Stage.md)的所有任务

调用 DAGScheduler 的 [failJobAndIndependentStages](DAGScheduler.md#failJobAndIndependentStages) 时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

defaultParallelism

</td>
<td markdown="block">

<span id="defaultParallelism"></span>

```scala
defaultParallelism(): Int
```

*默认并行度*

从 `SparkContext` 获取[默认并行度](../SparkContext.md#defaultParallelism)时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

executorLost

</td>
<td markdown="block">

<span id="executorLost"></span>

```scala
executorLost(
  executorId: String,
  reason: ExecutorLossReason): Unit
```

处理 executor 丢失事件

以下情况会使用：

* 调用 `HeartbeatReceiver` RPC 端点的 [expireDeadHosts](../HeartbeatReceiver.md#expireDeadHosts) 时

* 请求 `DriverEndpoint` RPC 端点[移除](DriverEndpoint.md#removeExecutor)（即 _不再跟踪_）以及[禁用](DriverEndpoint.md#disableExecutor)出故障的 executor 时，这里的故障指 executor 丢失或因某种原因被列入黑名单

</td>
</tr>
<tr markdown="1">
<td markdown="block">

killAllTaskAttempts

</td>
<td markdown="block">

<span id="killAllTaskAttempts"></span>

```scala
killAllTaskAttempts(
  stageId: Int,
  interruptThread: Boolean,
  reason: String): Unit
```

以下情况会使用：

* 调用 DAGScheduler 的 [handleTaskCompletion](DAGScheduler.md#handleTaskCompletion) 时

* 请求 `TaskSchedulerImpl` [取消阶段的所有任务](TaskSchedulerImpl.md#cancelTasks)时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

rootPool

</td>
<td markdown="block">

<span id="rootPool"></span>

```scala
rootPool: Pool
```

顶层（根）[可调度池](Pool.md)

以下情况会使用：

* 调用 `TaskSchedulerImpl` 的 [initialize](TaskSchedulerImpl.md#initialize) 时

* 调用 `SparkContext` 的 [getAllPools](../SparkContext.md) 和 [getPoolForName](../SparkContext.md) 时

* 调用 `TaskSchedulerImpl` 的 [resourceOffers](TaskSchedulerImpl.md#resourceOffers)、[checkSpeculatableTasks](TaskSchedulerImpl.md#checkSpeculatableTasks) 和 [removeExecutor](TaskSchedulerImpl.md#removeExecutor) 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

schedulingMode

</td>
<td markdown="block">

<span id="schedulingMode"></span>

```scala
schedulingMode: SchedulingMode
```

[调度模式](SchedulingMode.md)

以下情况会使用：

* [创建](TaskSchedulerImpl.md)和[初始化](TaskSchedulerImpl.md#initialize) `TaskSchedulerImpl` 时

* 调用 `SparkContext` 的 [getSchedulingMode](../SparkContext.md) 时

</td>
</tr>
<tr markdown="1">
<td markdown="block">

setDAGScheduler

</td>
<td markdown="block">

<span id="setDAGScheduler"></span>

```scala
setDAGScheduler(dagScheduler: DAGScheduler): Unit
```

关联一个 [DAGScheduler](DAGScheduler.md)

[创建](DAGScheduler.md#creating-instance) DAGScheduler 时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

start

</td>
<td markdown="block">

<span id="start"></span>

```scala
start(): Unit
```

启动 TaskScheduler

创建 [SparkContext](../SparkContext.md) 时使用

</td>
</tr>
<tr markdown="1">
<td markdown="block">

stop

</td>
<td markdown="block">

<span id="stop"></span>

```scala
stop(): Unit
```

停止 TaskScheduler

调用 DAGScheduler 的 [stop](DAGScheduler.md#stop) 时使用

</td>
</tr>
</table>

## 生命周期 { #lifecycle }

[创建 SparkContext](../SparkContext.md#creating-instance) 的过程中，会针对给定的 master URL 和[部署模式](../tools/spark-submit/index.md#deploy-mode)调用 [SparkContext.createTaskScheduler](../SparkContext.md#createTaskScheduler)，从而创建 `TaskScheduler`。

![TaskScheduler 借助 SchedulerBackend 支持不同的集群](../images/scheduler/taskscheduler-uses-schedulerbackend.png)

在 SparkContext 生命周期的这一时刻，内部的 `_taskScheduler` 指向该 TaskScheduler。随后，SparkContext 会[以阻塞方式向 HeartbeatReceiver RPC 端点发送 `TaskSchedulerIsSet` 消息](../HeartbeatReceiver.md#TaskSchedulerIsSet)，“通告”该 TaskScheduler 已可用。

以阻塞方式发送 `TaskSchedulerIsSet` 消息并收到响应后，立即[启动 TaskScheduler](#start)。

此时会设置[应用程序 ID](#applicationId) 和[应用程序尝试 ID](#applicationAttemptId)。`SparkContext` 用应用程序 ID 设置 Spark 属性 [spark.app.id](../SparkConf.md)，并配置 [SparkUI](../webui/SparkUI.md) 和 [BlockManager](../storage/BlockManager.md)。

!!! caution

    FIXME TaskScheduler 中把应用程序 ID 描述为“associated with the job.”（与作业关联），但我认为应该是“associated with the application”（与应用程序关联），因为一个应用程序可以有多个作业。

就在 SparkContext 完全初始化之前，会调用 [TaskScheduler.postStartHook](#postStartHook)。

[停止 SparkContext](../SparkContext.md) 的过程中，内部的 `_taskScheduler` 会被清空，即设为 `null`。

[停止 DAGScheduler](DAGScheduler.md#stop) 的过程中，会[停止 TaskScheduler](#stop)。

!!! warning

    FIXME 既然是 SparkContext 启动 TaskScheduler，那不也应该由 SparkContext 停止它吗？为什么现在是这样设计的？

## 启动后初始化 { #postStartHook }

```scala
postStartHook(): Unit
```

`postStartHook` 默认什么也不做，但允许自定义实现在启动后进行额外的初始化。

以下情况会使用 `postStartHook`：

* 创建 [SparkContext](../SparkContext.md) 时

* 调用 Spark on YARN 的 `YarnClusterScheduler` 的 postStartHook 时

## <span id="appId"></span>Spark 应用程序的唯一标识符 { #applicationId }

```scala
applicationId(): String
```

`applicationId` 是 Spark 应用程序的 *唯一标识符*，默认值为 *spark-application-[currentTimeMillis]*。

创建 [SparkContext](../SparkContext.md) 时会使用 `applicationId`。
