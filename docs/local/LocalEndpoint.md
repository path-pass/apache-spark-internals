# LocalEndpoint { #localendpoint }

`LocalEndpoint` 是 [LocalSchedulerBackend](#executorBackend) 的 `ThreadSafeRpcEndpoint`，以名称 **LocalSchedulerBackendEndpoint** 注册。

## 待审校 { #review-me }

仅在调用 `LocalSchedulerBackend` 的 <<spark-LocalSchedulerBackend.md#start, start>> 时<<creating-instance, 创建>> `LocalEndpoint`。

简单来说，`LocalEndpoint` 是 <<scheduler, TaskSchedulerImpl>> 与 <<executorBackend, LocalSchedulerBackend>> 之间的通信通道。`LocalEndpoint` 是一个（线程安全的）rpc:RpcEndpoint.md[RpcEndpoint]，在 Spark local 模式下托管一个 <<executor, executor>>（ID 为 `driver`，主机名为 `localhost`）。

[[messages]]
.LocalEndpoint 的 RPC 消息
[cols="1,3",options="header",width="100%"]
|===
| 消息
| 说明

| <<KillTask, KillTask>>
| 请求 <<executor, executor>> executor:Executor.md#killTask[杀死给定任务]

| <<ReviveOffers, ReviveOffers>>
| 调用 <<reviveOffers, reviveOffers>>

| <<StatusUpdate, StatusUpdate>>
|

| <<StopExecutor, StopExecutor>>
| 调用 <<executor, executor>> 的 executor:Executor.md#stop[stop]

|===

`LocalEndpoint` 启动时（作为 Spark local 初始化的一部分），会记录如下 INFO 日志：

```
INFO Executor: Starting executor ID driver on host localhost
INFO Executor: Using REPL class URI: http://192.168.1.4:56131
```

[[executor]]
`LocalEndpoint` 创建一个具有以下属性的 executor:Executor.md[]：

* [[localExecutorId]] executor:Executor.md#executorId[executor ID] 为 *driver*

* [[localExecutorHostname]] executor:Executor.md#executorHostname[主机名]为 *localhost*

* executor:Executor.md#userClassPath[用户自定义 CLASSPATH] 为 <<userClassPath, 用户自定义 CLASSPATH>>

* 启用 executor:Executor.md#isLocal[isLocal] 标志

之后，请求 `LocalEndpoint` 处理 RPC 消息 <<KillTask, KillTask>> 和 <<StopExecutor, StopExecutor>>，以及调用其 <<reviveOffers, reviveOffers>> 时，会使用该 <<executor, executor>>。

[[internal-registries]]
.LocalEndpoint 的内部属性（如注册表、计数器和标志）
[cols="1m,3",options="header",width="100%"]
|===
| 名称
| 说明

| freeCores
a| [[freeCores]] 可用于调度任务的空闲 CPU 核数

默认值：初始的 <<totalCores, CPU 核数>>（即 _totalCores_）

请求 `LocalEndpoint` 处理带有结束状态的 RPC 消息 <<StatusUpdate, StatusUpdate>> 时增加

调用 `LocalEndpoint` 的 <<reviveOffers, reviveOffers>> 且有任务要执行时减少

NOTE: 执行单个任务要占用配置 scheduler:TaskSchedulerImpl.md#CPUS_PER_TASK[spark.task.cpus] 指定的核数（默认值：`1`）。

调用 `LocalEndpoint` 的 <<reviveOffers, reviveOffers>> 时使用

|===

[[logging]]
[TIP]
====
为 `org.apache.spark.scheduler.local.LocalEndpoint` logger 启用 `INFO` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```
log4j.logger.org.apache.spark.scheduler.local.LocalEndpoint=INFO
```

参见<<../spark-logging.md#, 日志>>。 { #refer-to-spark-loggingmd-logging }
====

=== [[creating-instance]] 创建 LocalEndpoint 实例

创建 `LocalEndpoint` 需要以下参数：

* [[rpcEnv]] <<../index.md#, RpcEnv>>
* [[userClassPath]] 用户自定义类路径（`Seq[URL]`），即配置属性 <<spark-LocalSchedulerBackend.md#userClassPath, spark.executor.extraClassPath>>，仅用于创建 <<executor, Executor>>
* [[scheduler]] scheduler:TaskSchedulerImpl.md[TaskSchedulerImpl]
* [[executorBackend]] <<spark-LocalSchedulerBackend.md#, LocalSchedulerBackend>>
* [[totalCores]] CPU 核数（即 _totalCores_）

`LocalEndpoint` 初始化<<internal-registries, 内部注册表和计数器>>。

=== [[receive]] 处理单向 RPC 消息：`receive` 方法

[source, scala]
----
receive: PartialFunction[Any, Unit]
----

NOTE: `receive` 是 rpc:RpcEndpoint.md#receive[RpcEndpoint] 抽象的一部分。

`receive` 负责 *处理* RPC 消息 <<ReviveOffers, ReviveOffers>>、<<StatusUpdate, StatusUpdate>> 和 <<KillTask, KillTask>>。

==== [[ReviveOffers]] RPC 消息 `ReviveOffers`

[source, scala]
----
ReviveOffers()
----

<<receive, 收到>>该消息时，`LocalEndpoint` 执行 <<reviveOffers, reviveOffers>>。

NOTE: 仅在调用 `LocalSchedulerBackend` 的 <<spark-LocalSchedulerBackend.md#reviveOffers, reviveOffers>> 时发送 RPC 消息 `ReviveOffers`。

==== [[StatusUpdate]] RPC 消息 `StatusUpdate`

[source, scala]
----
StatusUpdate(
  taskId: Long,
  state: TaskState,
  serializedData: ByteBuffer)
----

<<receive, 收到>>该消息时，`LocalEndpoint` 用给定的 `taskId`、任务状态和数据，请求 <<scheduler, TaskSchedulerImpl>> scheduler:TaskSchedulerImpl.md#statusUpdate[处理任务状态更新]。

如果给定的 scheduler:Task.md#TaskState[TaskState] 是 *结束状态*（`FINISHED`、`FAILED`、`KILLED`、`LOST` 之一），`LocalEndpoint` 会将字段 <<freeCores, freeCores>> 的值增加 scheduler:TaskSchedulerImpl.md#CPUS_PER_TASK[spark.task.cpus] 配置指定的核数（默认值：`1`），然后执行 <<reviveOffers, reviveOffers>>。

NOTE: 仅在调用 `LocalSchedulerBackend` 的 <<spark-LocalSchedulerBackend.md#statusUpdate, statusUpdate>> 时发送 RPC 消息 `StatusUpdate`。

==== [[KillTask]] RPC 消息 `KillTask`

[source, scala]
----
KillTask(
  taskId: Long,
  interruptThread: Boolean,
  reason: String)
----

<<receive, 收到>>该消息时，`LocalEndpoint` 用给定的 `taskId`、`interruptThread` 标志和原因，请求唯一的 <<executor, Executor>> executor:Executor.md#killTask[杀死任务]。

NOTE: 仅在请求 `LocalSchedulerBackend` <<spark-LocalSchedulerBackend.md#killTask, 杀死任务>>时发送 RPC 消息 `KillTask`。

=== [[reviveOffers]] 重新发起资源 offer：`reviveOffers` 方法

[source, scala]
----
reviveOffers(): Unit
----

`reviveOffers`……FIXME

NOTE: 请求 `LocalEndpoint` <<receive, 处理 RPC 消息>>（即 <<ReviveOffers, ReviveOffers>> 和 <<StatusUpdate, StatusUpdate>>）时，会使用 `reviveOffers`。

=== [[receiveAndReply]] 处理需回复的 RPC 消息：`receiveAndReply` 方法

[source, scala]
----
receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit]
----

NOTE: `receiveAndReply` 是 rpc:RpcEndpoint.md#receiveAndReply[RpcEndpoint] 抽象的一部分。

`receiveAndReply` 只负责 *处理* RPC 消息 <<StopExecutor, StopExecutor>>。

==== [[StopExecutor]] RPC 消息 `StopExecutor`

[source, scala]
----
StopExecutor()
----

<<receiveAndReply, 收到>>该消息时，`LocalEndpoint` 调用唯一的 <<executor, Executor>> 的 executor:Executor.md#stop[stop]，并请求给定的 `RpcCallContext` 以 `true` 作为响应执行 `reply`。

NOTE: 仅在调用 `LocalSchedulerBackend` 的 <<spark-LocalSchedulerBackend.md#stop, stop>> 时发送 RPC 消息 `StopExecutor`。
