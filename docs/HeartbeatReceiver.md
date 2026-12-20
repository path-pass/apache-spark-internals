# HeartbeatReceiver RPC 端点 { #heartbeatreceiver-rpc-endpoint }

`HeartbeatReceiver` 是一种 [ThreadSafeRpcEndpoint](rpc/RpcEndpoint.md#ThreadSafeRpcEndpoint)，以名称 **HeartbeatReceiver** 注册在 driver 上。

`HeartbeatReceiver` 接收来自 executor 的 [Heartbeat](#Heartbeat) 消息，其中包含累加器更新（任务指标和 Spark 应用程序的累加器），并[把它们转交给 TaskScheduler](scheduler/TaskScheduler.md#executorHeartbeatReceived)。

![HeartbeatReceiver RPC 端点与来自 executor 的心跳](images/executor/HeartbeatReceiver-Heartbeat.png)

Spark 应用程序启动后（即创建 [SparkContext](SparkContext.md) 时），会立即注册 `HeartbeatReceiver`。

`HeartbeatReceiver` 是一种 [SparkListener](SparkListener.md)，用于接收关于[新 executor](#onExecutorAdded) 或[不再可用的 executor](#onExecutorRemoved) 的通知。

## 创建实例 { #creating-instance }

创建 `HeartbeatReceiver` 需要以下参数：

* <span id="sc"> [SparkContext](SparkContext.md)
* <span id="clock"> `Clock`（默认值：`SystemClock`）

[创建](SparkContext-creating-instance-internals.md#_heartbeatReceiver) `SparkContext` 时，会创建 `HeartbeatReceiver`

## <span id="scheduler"> TaskScheduler { #taskscheduler }

`HeartbeatReceiver` 管理一个指向 [TaskScheduler](scheduler/TaskScheduler.md) 的引用。

## RPC 消息 { #rpc-messages }

### <span id="ExecutorRemoved"> ExecutorRemoved { #executorremoved }

属性：

* Executor ID

`HeartbeatReceiver` 收到 [executor 不再可用](#removeExecutor)的通知时，会发送该消息

收到该消息时，`HeartbeatReceiver` 从内部注册表 [executorLastSeen](#executorLastSeen) 中移除该 executor。

### <span id="ExecutorRegistered"> ExecutorRegistered { #executorregistered }

属性：

* Executor ID

`HeartbeatReceiver` 收到[新 executor 已注册](#addExecutor)的通知时，会发送该消息

收到该消息时，`HeartbeatReceiver` 在内部注册表 [executorLastSeen](#executorLastSeen) 中登记该 executor 及当前时间。

### <span id="ExpireDeadHosts"> ExpireDeadHosts { #expiredeadhosts }

无属性

收到该消息时，`HeartbeatReceiver` 会记录如下 TRACE 日志：

```text
Checking for hosts with no recent heartbeats in HeartbeatReceiver.
```

对于内部注册表 [executorLastSeen](#executorLastSeen) 中的每个 executor，检查距上次记录该 executor 的活动时间是否仍在 [spark.network.timeout](#spark.network.timeout) 规定的时限内。

对于每个超时的 executor，`HeartbeatReceiver` 会记录如下 WARN 日志：

```text
Removing executor [executorId] with no recent heartbeats: [time] ms exceeds timeout [timeout] ms
```

`HeartbeatReceiver` 以 `SlaveLost("Executor heartbeat timed out after [timeout] ms"` 为参数，调用 [TaskScheduler.executorLost](scheduler/TaskScheduler.md#executorLost)。

针对该 executor，在 [killExecutorThread](#killExecutorThread) 上异步调用 `SparkContext.killAndReplaceExecutor`。

该 executor 会从内部注册表 [executorLastSeen](#executorLastSeen) 中移除。

### <span id="Heartbeat"> Heartbeat { #heartbeat }

属性：

* Executor ID
* [AccumulatorV2](accumulators/AccumulatorV2.md) 更新（按任务 ID）
* [BlockManagerId](storage/BlockManagerId.md)
* `ExecutorMetrics` 峰值（按阶段 ID 和阶段尝试 ID）

`Executor` [告知自己仍然存活并上报任务指标](executor/Executor.md#reportHeartBeat)时，会发送该消息。

收到该消息时，`HeartbeatReceiver` 在内部注册表 [executorLastSeen](#executorLastSeen) 中查找 executor `executorId`。

如果找到该 executor，`HeartbeatReceiver` 会在内部注册表 [executorLastSeen](#executorLastSeen) 中更新收到心跳的时间。

`HeartbeatReceiver` 通过 [Clock](#clock) 获取当前时间。

然后，`HeartbeatReceiver` 提交一个异步任务，通过内部引用 [TaskScheduler](#scheduler) 通知 `TaskScheduler` [已收到该 executor 的心跳](scheduler/TaskScheduler.md#executorHeartbeatReceived)。`HeartbeatReceiver` 向该 executor 回发一个 `HeartbeatResponse`，其中包含 `TaskScheduler` 的响应，说明该 executor 是否已注册，以便它在需要时重新注册。

但如果在内部注册表 [executorLastSeen](#executorLastSeen) 中没有找到该 executor，即该 executor 之前未注册，会记录如下 DEBUG 日志，并通过响应通知该 executor 重新注册。

```text
Received heartbeat from unknown executor [executorId]
```

在极少数情况下，如果 `HeartbeatReceiver` 尚未设置 [TaskScheduler](#scheduler)，会记录如下 WARN 日志，并通过响应通知该 executor 重新注册。

```text
Dropping [heartbeat] because TaskScheduler is not ready yet
```

### <span id="TaskSchedulerIsSet"> TaskSchedulerIsSet { #taskschedulerisset }

无属性

`SparkContext` [告知 `TaskScheduler` 已可用](SparkContext-creating-instance-internals.md#TaskSchedulerIsSet)时，会发送该消息。

收到该消息时，`HeartbeatReceiver` 设置指向 `TaskScheduler` 的内部引用。

## <span id="onExecutorAdded"> onExecutorAdded { #onexecutoradded }

```scala
onExecutorAdded(
  executorAdded: SparkListenerExecutorAdded): Unit
```

`onExecutorAdded` [向自身发送 ExecutorRegistered 消息](#addExecutor)。

`onExecutorAdded` 是 [SparkListener](SparkListener.md#onExecutorAdded) 抽象的一部分。

### <span id="addExecutor"> addExecutor { #addexecutor }

```scala
addExecutor(
  executorId: String): Option[Future[Boolean]]
```

`addExecutor`……FIXME

## <span id="onExecutorRemoved"> onExecutorRemoved { #onexecutorremoved }

```scala
onExecutorRemoved(
  executorRemoved: SparkListenerExecutorRemoved): Unit
```

`onExecutorRemoved` [移除该 executor](#removeExecutor)。

`onExecutorRemoved` 是 [SparkListener](SparkListener.md#onExecutorRemoved) 抽象的一部分。

### <span id="removeExecutor"> removeExecutor { #removeexecutor }

```scala
removeExecutor(
  executorId: String): Option[Future[Boolean]]
```

`removeExecutor`……FIXME

## <span id="onStart"> 启动 HeartbeatReceiver { #starting-heartbeatreceiver }

```scala
onStart(): Unit
```

`onStart` 在 [eventLoopThread](#eventLoopThread) 上每隔 [spark.network.timeoutInterval](configuration-properties.md#spark.network.timeoutInterval) 以阻塞方式发送一次 [ExpireDeadHosts](#ExpireDeadHosts) 消息。

`onStart` 是 [RpcEndpoint](rpc/RpcEndpoint.md#onStart) 抽象的一部分。

## <span id="onStop"> 停止 HeartbeatReceiver { #stopping-heartbeatreceiver }

```scala
onStop(): Unit
```

`onStop` 关闭线程池 [eventLoopThread](#eventLoopThread) 和 [killExecutorThread](#killExecutorThread)。

`onStop` 是 [RpcEndpoint](rpc/RpcEndpoint.md#onStop) 抽象的一部分。

## <span id="receiveAndReply"> 处理双向消息 { #handling-two-way-messages }

```scala
receiveAndReply(
  context: RpcCallContext): PartialFunction[Any, Unit]
```

`receiveAndReply`……FIXME

`receiveAndReply` 是 [RpcEndpoint](rpc/RpcEndpoint.md#receiveAndReply) 抽象的一部分。

## 线程池 { #thread-pools }

### <span id="killExecutorThread"><span id="kill-executor-thread"> kill-executor-thread { #kill-executor-thread }

`killExecutorThread` 是使用单个守护线程的 [ScheduledThreadPoolExecutor]({{ java.api }}/java/util/concurrent/ScheduledThreadPoolExecutor.html)。

该线程池的名称是 **kill-executor-thread**。

### <span id="eventLoopThread"><span id="heartbeat-receiver-event-loop-thread"> heartbeat-receiver-event-loop-thread { #heartbeat-receiver-event-loop-thread }

`eventLoopThread` 是使用单个守护线程的 [ScheduledThreadPoolExecutor]({{ java.api }}/java/util/concurrent/ScheduledThreadPoolExecutor.html)。

该线程池的名称是 **heartbeat-receiver-event-loop-thread**。

## <span id="expireDeadHosts"> 清理心跳超时的主机 { #expiring-dead-hosts }

```scala
expireDeadHosts(): Unit
```

`expireDeadHosts`……FIXME

请求 `HeartbeatReceiver` [接收 ExpireDeadHosts 消息](#receiveAndReply)时，会使用 `expireDeadHosts`。

## 日志 { #logging }

为 `org.apache.spark.HeartbeatReceiver` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.HeartbeatReceiver=ALL
```

参见[日志](spark-logging.md)。
