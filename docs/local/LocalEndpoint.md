# LocalEndpoint { #localendpoint }

`LocalEndpoint` 是 [LocalSchedulerBackend](#executorBackend) 的 `ThreadSafeRpcEndpoint`，以名称 **LocalSchedulerBackendEndpoint** 注册。

## 待审校 { #review-me }

仅在调用 `LocalSchedulerBackend` 的 [start](LocalSchedulerBackend.md) 时[创建](#creating-instance) `LocalEndpoint`。

简单来说，`LocalEndpoint` 是 [TaskSchedulerImpl](#scheduler) 与 [LocalSchedulerBackend](#executorBackend) 之间的通信通道。`LocalEndpoint` 是一个（线程安全的）[RpcEndpoint](../rpc/RpcEndpoint.md)，在 Spark local 模式下托管一个 [executor](#executor)（ID 为 `driver`，主机名为 `localhost`）。

<span id="messages"></span>

**LocalEndpoint 的 RPC 消息**

| 消息 | 说明 |
|---|---|
| [KillTask](#KillTask) | 请求 [executor](#executor) [杀死给定任务](../executor/Executor.md) |
| [ReviveOffers](#ReviveOffers) | 调用 [reviveOffers](#reviveOffers) |
| [StatusUpdate](#StatusUpdate) |  |
| [StopExecutor](#StopExecutor) | 调用 [executor](#executor) 的 [stop](../executor/Executor.md) |

`LocalEndpoint` 启动时（作为 Spark local 初始化的一部分），会记录如下 INFO 日志：

```
INFO Executor: Starting executor ID driver on host localhost
INFO Executor: Using REPL class URI: http://192.168.1.4:56131
```

<span id="executor"></span>
`LocalEndpoint` 创建一个具有以下属性的 [Executor](../executor/Executor.md)：

* <span id="localExecutorId"></span> [executor ID](../executor/Executor.md#executorId) 为 *driver*

* <span id="localExecutorHostname"></span> [主机名](../executor/Executor.md#executorHostname)为 *localhost*

* [用户自定义 CLASSPATH](../executor/Executor.md#userClassPath) 为[用户自定义 CLASSPATH](#userClassPath)

* 启用 [isLocal](../executor/Executor.md#isLocal) 标志

之后，请求 `LocalEndpoint` 处理 RPC 消息 [KillTask](#KillTask) 和 [StopExecutor](#StopExecutor)，以及调用其 [reviveOffers](#reviveOffers) 时，会使用该 [executor](#executor)。

<span id="internal-registries"></span>

**LocalEndpoint 的内部属性（如注册表、计数器和标志）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">名称</th>
<th markdown="span">说明</th>
</tr>
<tr markdown="1">
<td markdown="block">

freeCores

</td>
<td markdown="block">

<span id="freeCores"></span> 可用于调度任务的空闲 CPU 核数

默认值：初始的 [CPU 核数](#totalCores)（即 _totalCores_）

请求 `LocalEndpoint` 处理带有结束状态的 RPC 消息 [StatusUpdate](#StatusUpdate) 时增加

调用 `LocalEndpoint` 的 [reviveOffers](#reviveOffers) 且有任务要执行时减少

!!! note

    执行单个任务要占用配置 [spark.task.cpus](../scheduler/TaskSchedulerImpl.md#CPUS_PER_TASK) 指定的核数（默认值：`1`）。

调用 `LocalEndpoint` 的 [reviveOffers](#reviveOffers) 时使用

</td>
</tr>
</table>

<span id="logging"></span>

!!! tip

    为 `org.apache.spark.scheduler.local.LocalEndpoint` logger 启用 `INFO` 日志级别，即可查看其内部运行情况。

    在 `conf/log4j.properties` 中添加以下内容：

    ```
    log4j.logger.org.apache.spark.scheduler.local.LocalEndpoint=INFO
    ```

    参见[日志](../spark-logging.md)。

## 创建 LocalEndpoint 实例 { #creating-instance }

创建 `LocalEndpoint` 需要以下参数：

* <span id="rpcEnv"></span> [RpcEnv](../rpc/RpcEnv.md)
* <span id="userClassPath"></span> 用户自定义类路径（`Seq[URL]`），即配置属性 [spark.executor.extraClassPath](LocalSchedulerBackend.md)，仅用于创建 [Executor](#executor)
* <span id="scheduler"></span> [TaskSchedulerImpl](../scheduler/TaskSchedulerImpl.md)
* <span id="executorBackend"></span> [LocalSchedulerBackend](LocalSchedulerBackend.md)
* <span id="totalCores"></span> CPU 核数（即 _totalCores_）

`LocalEndpoint` 初始化[内部注册表和计数器](#internal-registries)。

## 处理单向 RPC 消息：`receive` 方法 { #receive }

```scala
receive: PartialFunction[Any, Unit]
```

!!! note

    `receive` 是 [RpcEndpoint](../rpc/RpcEndpoint.md#receive) 抽象的一部分。

`receive` 负责 *处理* RPC 消息 [ReviveOffers](#ReviveOffers)、[StatusUpdate](#StatusUpdate) 和 [KillTask](#KillTask)。

### RPC 消息 `ReviveOffers` { #ReviveOffers }

```scala
ReviveOffers()
```

[收到](#receive)该消息时，`LocalEndpoint` 执行 [reviveOffers](#reviveOffers)。

!!! note

    仅在调用 `LocalSchedulerBackend` 的 [reviveOffers](LocalSchedulerBackend.md) 时发送 RPC 消息 `ReviveOffers`。

### RPC 消息 `StatusUpdate` { #StatusUpdate }

```scala
StatusUpdate(
  taskId: Long,
  state: TaskState,
  serializedData: ByteBuffer)
```

[收到](#receive)该消息时，`LocalEndpoint` 用给定的 `taskId`、任务状态和数据，请求 [TaskSchedulerImpl](#scheduler) [处理任务状态更新](../scheduler/TaskSchedulerImpl.md#statusUpdate)。

如果给定的 [TaskState](../scheduler/Task.md#TaskState) 是 *结束状态*（`FINISHED`、`FAILED`、`KILLED`、`LOST` 之一），`LocalEndpoint` 会将字段 [freeCores](#freeCores) 的值增加 [spark.task.cpus](../scheduler/TaskSchedulerImpl.md#CPUS_PER_TASK) 配置指定的核数（默认值：`1`），然后执行 [reviveOffers](#reviveOffers)。

!!! note

    仅在调用 `LocalSchedulerBackend` 的 [statusUpdate](LocalSchedulerBackend.md) 时发送 RPC 消息 `StatusUpdate`。

### RPC 消息 `KillTask` { #KillTask }

```scala
KillTask(
  taskId: Long,
  interruptThread: Boolean,
  reason: String)
```

[收到](#receive)该消息时，`LocalEndpoint` 用给定的 `taskId`、`interruptThread` 标志和原因，请求唯一的 [Executor](#executor) [杀死任务](../executor/Executor.md)。

!!! note

    仅在请求 `LocalSchedulerBackend` [杀死任务](LocalSchedulerBackend.md)时发送 RPC 消息 `KillTask`。

## 重新发起资源 offer：`reviveOffers` 方法 { #reviveOffers }

```scala
reviveOffers(): Unit
```

`reviveOffers`……FIXME

!!! note

    请求 `LocalEndpoint` [处理 RPC 消息](#receive)（即 [ReviveOffers](#ReviveOffers) 和 [StatusUpdate](#StatusUpdate)）时，会使用 `reviveOffers`。

## 处理需回复的 RPC 消息：`receiveAndReply` 方法 { #receiveAndReply }

```scala
receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit]
```

!!! note

    `receiveAndReply` 是 [RpcEndpoint](../rpc/RpcEndpoint.md#receiveAndReply) 抽象的一部分。

`receiveAndReply` 只负责 *处理* RPC 消息 [StopExecutor](#StopExecutor)。

### RPC 消息 `StopExecutor` { #StopExecutor }

```scala
StopExecutor()
```

[收到](#receiveAndReply)该消息时，`LocalEndpoint` 调用唯一的 [Executor](#executor) 的 [stop](../executor/Executor.md)，并请求给定的 `RpcCallContext` 以 `true` 作为响应执行 `reply`。

!!! note

    仅在调用 `LocalSchedulerBackend` 的 [stop](LocalSchedulerBackend.md) 时发送 RPC 消息 `StopExecutor`。
