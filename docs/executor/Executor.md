# Executor { #executor }

## 创建实例 { #creating-instance }

创建 `Executor` 需要以下参数：

* <span id="executorId"> Executor ID
* <span id="executorHostname"> 主机名
* <span id="env"> [SparkEnv](../SparkEnv.md)
* [用户定义的 jar](#userClassPath)
* [isLocal 标志](#isLocal)
* <span id="uncaughtExceptionHandler"> `UncaughtExceptionHandler`（默认：`SparkUncaughtExceptionHandler`）
* <span id="resources"> 资源（`Map[String, ResourceInformation]`）

以下情况会创建 `Executor`：

* `CoarseGrainedExecutorBackend` 向 driver 注册后，收到[处理 RegisteredExecutor 消息](CoarseGrainedExecutorBackend.md#RegisteredExecutor)的请求时
* [创建](../local/LocalEndpoint.md#executor) `LocalEndpoint` 时

### 创建时 { #when-created }

创建时，`Executor` 会记录如下 INFO 日志：

```text
Starting executor ID [executorId] on host [executorHostname]
```

（仅限[非本地](#isLocal)模式）`Executor` 把 `SparkUncaughtExceptionHandler` 设为默认处理器，线程因未捕获的异常而意外终止时会调用它。

（仅限[非本地](#isLocal)模式）`Executor` 请求 [BlockManager](../SparkEnv.md#blockManager) 使用 [SparkConf](../SparkEnv.md#conf) 中的 [Spark 应用程序 ID](../SparkConf.md#getAppId) 进行[初始化](../storage/BlockManager.md#initialize)。

<span id="creating-instance-BlockManager-shuffleMetricsSource">

（仅限[非本地](#isLocal)模式）`Executor` 请求 [MetricsSystem](../SparkEnv.md#metricsSystem) [注册](../metrics/MetricsSystem.md#registerSource)以下指标源：

* [ExecutorSource](#executorSource)
* `JVMCPUSource`
* [ExecutorMetricsSource](#executorMetricsSource)
* [BlockManager](../SparkEnv.md#blockManager) 的 [ShuffleMetricsSource](../storage/BlockManager.md#shuffleMetricsSource)

`Executor` 通过 `SparkEnv` 访问 [MetricsSystem](../SparkEnv.md#metricsSystem) 和 [BlockManager](../SparkEnv.md#blockManager)。

`Executor` [创建任务类加载器](#createClassLoader)（可选择启用 [REPL 支持](#addReplClassLoaderIfNeeded)），并请求系统 `Serializer` [把它用作默认类加载器](../serializer/Serializer.md#setDefaultClassLoader)（用于反序列化任务）。

`Executor` [开始发送带有活动任务指标的心跳](#startDriverHeartbeater)。

## <span id="plugins"> PluginContainer { #plugincontainer }

`Executor` 使用 [SparkEnv](#env) 和 [resources](#resources) 创建一个 [PluginContainer](../plugins/PluginContainer.md#apply)。

[启动任务](#launchTask)时，会用该 `PluginContainer` 创建 [TaskRunner](TaskRunner.md#plugins)。

在 [stop](#stop) 中会调用该 `PluginContainer` 的 [shutdown](../plugins/PluginContainer.md#shutdown)。

## <span id="executorSource"> ExecutorSource { #executorsource }

[创建](#creating-instance)时，`Executor` 使用 [threadPool](#threadPool)、[executorId](#executorId) 和 [schemes](#schemes) 创建一个 [ExecutorSource](ExecutorSource.md)。

随后（在本地和非本地模式下）该 `ExecutorSource` 会[注册](../metrics/MetricsSystem.md#registerSource)到应用程序的 [MetricsSystem](../SparkEnv.md#metricsSystem)，用于[报告指标](../metrics/MetricsSystem.md#report)。

[TaskRunner](TaskRunner.md) 完成[任务执行](TaskRunner.md#run)后，会立即更新这些指标。

## <span id="executorMetricsSource"> ExecutorMetricsSource { #executormetricssource }

如果启用了 [spark.metrics.executorMetricsSource.enabled](../metrics/configuration-properties.md#spark.metrics.executorMetricsSource.enabled)，`Executor` 会在[初始化](#creating-instance)过程中创建一个 [ExecutorMetricsSource](ExecutorMetricsSource.md)。

`Executor` 使用 `ExecutorMetricsSource` 创建 [ExecutorMetricsPoller](#metricsPoller)。

如果 [isLocal](#isLocal) 标志为 `false`，`Executor` 会在[初始化](#creating-instance)过程中立即调用 `ExecutorMetricsSource` 的 [register](ExecutorMetricsSource.md#register)。

## <span id="metricsPoller"> ExecutorMetricsPoller { #executormetricspoller }

[初始化](#creating-instance)过程中，`Executor` 使用以下参数创建一个 [ExecutorMetricsPoller](ExecutorMetricsPoller.md)：

* [SparkEnv](#env) 的 [MemoryManager](../SparkEnv.md#memoryManager)
* [spark.executor.metrics.pollingInterval](../configuration-properties.md#spark.executor.metrics.pollingInterval)
* [ExecutorMetricsSource](#executorMetricsSource)

`Executor` [创建](#creating-instance)时会立即调用 `ExecutorMetricsPoller` 的 [start](ExecutorMetricsPoller.md#start)，执行自身的 [stop](#stop) 时则会调用 `ExecutorMetricsPoller` 的 [stop](ExecutorMetricsPoller.md#stop)。

`TaskRunner` 分别在 [run](TaskRunner.md#run) 开始和结束时调用 `ExecutorMetricsPoller` 的 [onTaskStart](ExecutorMetricsPoller.md#onTaskStart) 和 [onTaskCompletion](ExecutorMetricsPoller.md#onTaskCompletion)。

如果启用了 [pollOnHeartbeat](#pollOnHeartbeat)，调用 `Executor` 的 [reportHeartBeat](#reportHeartBeat) 时，它会调用 `ExecutorMetricsPoller` 的 [poll](ExecutorMetricsPoller.md#poll)。

## <span id="updateDependencies"> 拉取文件和 Jar 依赖 { #fetching-file-and-jar-dependencies }

```scala
updateDependencies(
  newFiles: Map[String, Long],
  newJars: Map[String, Long]): Unit
```

`updateDependencies` 拉取给定的 `newFiles` 中缺失或已过期的额外文件。对于每个……FIXME……的名称-时间戳对，`updateDependencies` 会记录如下 INFO 日志：

```text
Fetching [name] with timestamp [timestamp]
```

`updateDependencies` 拉取给定的 `newJars` 中缺失或已过期的额外 jar。对于每个……FIXME……的名称-时间戳对，`updateDependencies` 会记录如下 INFO 日志：

```text
Fetching [name] with timestamp [timestamp]
```

`updateDependencies` 把[文件拉取](../Utils.md#fetchFile)到 [SparkFiles 根目录](../SparkFiles.md#getRootDirectory)。

`updateDependencies`……FIXME

以下情况会使用 `updateDependencies`：

* 请求 `TaskRunner` [启动](TaskRunner.md#run)（并运行任务）时

## <span id="maxResultSize"> spark.driver.maxResultSize { #sparkdrivermaxresultsize }

`TaskRunner` [运行任务](TaskRunner.md#run)并[决定如何处理序列化后的任务结果](TaskRunner.md#run-serializedResult)时，`Executor` 会用到 [spark.driver.maxResultSize](../configuration-properties.md#spark.driver.maxResultSize)。

## <span id="maxDirectResultSize"> 直接结果的大小上限 { #maximum-size-of-direct-results }

请求 `TaskRunner` [运行任务](TaskRunner.md#run)（并[确定序列化任务结果的类型](TaskRunner.md#run-serializedResult)）时，`Executor` 使用 [spark.task.maxDirectResultSize](../configuration-properties.md#spark.task.maxDirectResultSize) 和 [spark.rpc.message.maxSize](../rpc/RpcUtils.md#maxMessageSizeBytes) 中的较小值。

## <span id="isLocal"> isLocal 标志 { #islocal-flag }

[创建](#creating-instance) `Executor` 时会传入 `isLocal` 标志，用于表示是否为非本地模式（即 executor 和 Spark 应用程序是使用 `local` 还是特定集群的 master URL 运行）。

`isLocal` 默认为 `false`；请求 `CoarseGrainedExecutorBackend` [处理 RegisteredExecutor 消息](CoarseGrainedExecutorBackend.md#RegisteredExecutor)时，也会显式设为 `false`。

[创建](../local/LocalEndpoint.md#executor) `LocalEndpoint` 时，`isLocal` 设为 `true`

## <span id="userClassPathFirst"><span id="spark.executor.userClassPathFirst"> spark.executor.userClassPathFirst { #sparkexecutoruserclasspathfirst }

[创建](#creating-instance)时，`Executor` 会读取配置属性 [spark.executor.userClassPathFirst](../configuration-properties.md#spark.executor.userClassPathFirst) 的值。

启用该属性后，调用 `Executor` 的 [createClassLoader](#createClassLoader)（以及 [addReplClassLoaderIfNeeded](#addReplClassLoaderIfNeeded)）时会使用 `ChildFirstURLClassLoader`（而不是 `MutableURLClassLoader`）。

## <span id="userClassPath"> 用户定义的 Jar { #user-defined-jars }

[创建](#creating-instance) `Executor` 时会传入用户定义的 jar。默认不传入任何用户定义的 jar。

这些 jar 通过配置属性 [spark.executor.extraClassPath](../configuration-properties.md#spark.executor.extraClassPath) 指定（经由 `CoarseGrainedExecutorBackend` 的命令行选项 [--user-class-path](CoarseGrainedExecutorBackend.md#main)）。

## <span id="runningTasks"> 运行中任务注册表 { #running-tasks-registry }

```scala
runningTasks: Map[Long, TaskRunner]
```

`Executor` 按任务 ID 跟踪 [TaskRunner](TaskRunner.md)。

## <span id="heartbeatReceiverRef"> HeartbeatReceiver RPC 端点引用 { #heartbeatreceiver-rpc-endpoint-reference }

`Executor` 在[创建](#creating-instance)时会为运行在 driver 上的 [HeartbeatReceiver](../HeartbeatReceiver.md) 创建一个 [RPC 端点引用](../rpc/RpcUtils.md#makeDriverRef)。

调用 `Executor` 的 [reportHeartBeat](#reportHeartBeat) 时会使用该 RPC 端点引用。

## <span id="launchTask"> 启动任务 { #launching-task }

```scala
launchTask(
  context: ExecutorBackend,
  taskDescription: TaskDescription): Unit
```

`launchTask` 使用给定的 [ExecutorBackend](ExecutorBackend.md)、[TaskDescription](../scheduler/TaskDescription.md) 和 [PluginContainer](#plugins) 创建一个 [TaskRunner](TaskRunner.md)，并把它添加到内部注册表 [runningTasks](#runningTasks) 中。

`launchTask` 请求名为 [Executor task launch worker](#threadPool) 的线程池在稍后的某个时刻执行该 `TaskRunner`。

如果 [decommissioned](#decommissioned) 标志为 `true`，`launchTask` 会记录如下 ERROR 日志：

```text
Launching a task while in decommissioned state.
```

![在 executor 上使用 TaskRunner 启动任务](../images/executor/executor-taskrunner-executorbackend.png)

以下情况会使用 `launchTask`：

* 请求 `CoarseGrainedExecutorBackend` [处理 LaunchTask 消息](CoarseGrainedExecutorBackend.md#LaunchTask)时
* 调用 [LocalSchedulerBackend](../local/LocalSchedulerBackend.md) 的 RPC 端点 `LocalEndpoint` 的 [reviveOffers](../local/LocalEndpoint.md#reviveOffers) 时

## <span id="startDriverHeartbeater"><span id="heartbeats-and-active-task-metrics"> 发送心跳和活动任务指标 { #sending-heartbeats-and-active-tasks-metrics }

executor 每隔 [spark.executor.heartbeatInterval](../configuration-properties.md#spark.executor.heartbeatInterval)（默认 `10s`，并带有随机的初始延迟，以免不同 executor 的心跳在 driver 上堆积）向 driver 发送[活动任务的指标](#metrics)。

![executor 使用 HeartbeatReceiver 端点报告任务指标](../images/executor/executor-heartbeatReceiver-endpoint.png)

executor 使用[心跳发送线程](#heartbeater)发送心跳。

![HeartbeatReceiver 的 Heartbeat 消息处理器](../images/executor/HeartbeatReceiver-Heartbeat.png)

对于内部注册表 [runningTasks](#runningTasks) 中各个 [TaskRunner](TaskRunner.md) 所对应的[任务](../scheduler/Task.md)，executor 都会计算其指标，并将这些指标连同累加器一起放入心跳消息中。

以阻塞方式向 [HeartbeatReceiver RPC 端点](../HeartbeatReceiver.md)发送一条 [Heartbeat](../HeartbeatReceiver.md#Heartbeat) 消息，其中包含 executor ID、按任务 ID 分组的所有累加器更新以及 [BlockManagerId](../storage/BlockManagerId.md)。

如果响应[要求重新注册 BlockManager](../HeartbeatReceiver.md#Heartbeat)，`Executor` 会记录如下 INFO 日志：

```text
Told to re-register on heartbeat
```

然后调用 `BlockManager` 的 [reregister](../storage/BlockManager.md#reregister)。

内部计数器 [heartbeatFailures](#heartbeatFailures) 被重置。

如果与 driver 通信出现任何问题，`Executor` 会记录如下 WARN 日志：

```text
Issue communicating with driver in heartbeater
```

`Executor` 将内部计数器 [heartbeatFailures](#heartbeatFailures) 加一，然后检查其值是否小于 [spark.executor.heartbeat.maxFailures](../configuration-properties.md#spark.executor.heartbeat.maxFailures)。如果超过该值，会记录如下 ERROR 日志：

```text
Exit as unable to send heartbeats to driver more than [HEARTBEAT_MAX_FAILURES] times
```

executor 随即退出（使用 `System.exit`，退出码为 56）。

## <span id="heartbeater"> 心跳发送线程 { #heartbeat-sender-thread }

`heartbeater` 是一个只有单个线程的 `ScheduledThreadPoolExecutor`（[Java]({{ java.api }}/java/util/concurrent/ScheduledThreadPoolExecutor.html)）。

该线程池的名称是 **driver-heartbeater**。

## <span id="threadPool"> 线程池 Executor task launch worker { #executor-task-launch-worker-thread-pool }

[创建](#creating-instance)时，`Executor` 会创建一个名为 **Executor task launch worker-[ID]** 的缓存线程池 `threadPool`（由守护线程组成）（其中 `ID` 是任务 ID）。

线程池 `threadPool` 用于[启动任务](#launchTask)。

## Executor 内存 { #executor-memory }

每个 executor 的内存量通过配置属性 [spark.executor.memory](../configuration-properties.md#spark.executor.memory) 设置。同一个应用程序的所有 executor 都会获得相同的可用内存。

在 standalone Master 的 Web UI 中，这个值显示为 **Memory per Node**。

![Spark Standalone Web UI 中的 Memory per Node](../images/executor/spark-standalone-webui-memory-per-node.png)

## <span id="reportHeartBeat"> 向 driver 发送带有活动任务部分指标的心跳 { #heartbeating-with-partial-metrics-for-active-tasks-to-driver }

```scala
reportHeartBeat(): Unit
```

`reportHeartBeat` 从[当前正在运行的任务](#runningTasks)（*活动任务*）中，收集那些已完成[任务](TaskRunner.md#task)反序列化的 [TaskRunner](TaskRunner.md)。此时，相应的任务要么已准备好执行，要么已经开始执行。

[TaskRunner](TaskRunner.md) 在[运行任务](TaskRunner.md#run)时会反序列化其[任务](TaskRunner.md#task)。

对于每个正在运行的任务，`reportHeartBeat` 会取出其 [TaskMetrics](../scheduler/Task.md#metrics)，并执行以下操作：

* 请求[合并 ShuffleRead 指标](TaskMetrics.md#mergeShuffleReadMetrics)
* [设置 jvmGCTime 指标](TaskMetrics.md#setJvmGCTime)

接着，`reportHeartBeat` 为每个任务记录[内部和外部累加器](TaskMetrics.md#accumulators)的最新值。

!!! note
    内部累加器是任务的指标，外部累加器则是用户在 Spark 应用程序中创建的累加器。

`reportHeartBeat` 以阻塞方式向 driver 上的 [HeartbeatReceiver](#heartbeatReceiverRef) 发送一条 [Heartbeat](../HeartbeatReceiver.md#Heartbeat) 消息。`reportHeartBeat` 使用配置属性 [spark.executor.heartbeatInterval](../configuration-properties.md#spark.executor.heartbeatInterval) 的值作为 RPC 超时时间。

!!! note
    `Heartbeat` 消息包含 executor 标识符、累加器更新以及 [BlockManager](../storage/BlockManager.md) 的标识符。

如果 [HeartbeatReceiver](#heartbeatReceiverRef) 返回的响应要求重新注册 `BlockManager`，`reportHeartBeat` 会记录如下 INFO 日志，并请求 `BlockManager` [重新注册](../storage/BlockManager.md#reregister)（这会将 `BlockManager` 管理的数据块注册到 driver）。

```text
Told to re-register on heartbeat
```

当 [TaskScheduler](../scheduler/TaskScheduler.md#executorHeartbeatReceived) 或 [HeartbeatReceiver](../HeartbeatReceiver.md#Heartbeat) 中的任一方没有该 executor 的相关信息时，`HeartbeatResponse` 会要求 `BlockManager` 重新注册。

成功发送 `Heartbeat` 后，`reportHeartBeat` 会重置内部计数器 [heartbeatFailures](#heartbeatFailures)。

如果出现非致命异常，日志中会出现以下 WARN 消息（后面跟着堆栈跟踪）。

```text
Issue communicating with driver in heartbeater
```

每次失败，`reportHeartBeat` 都会把[心跳失败次数](#heartbeatFailures)加一，上限为配置属性 [spark.executor.heartbeat.maxFailures](../configuration-properties.md#spark.executor.heartbeat.maxFailures)。心跳失败次数达到上限时，`reportHeartBeat` 会记录如下 ERROR 日志，executor 随即以错误码 `56` 终止。

```text
Exit as unable to send heartbeats to driver more than [HEARTBEAT_MAX_FAILURES] times
```

以下情况会使用 `reportHeartBeat`：

* 请求 `Executor` [安排定期向 driver 报告心跳和活动任务部分指标的任务](#startDriverHeartbeater)时（每隔 [spark.executor.heartbeatInterval](../configuration-properties.md#spark.executor.heartbeatInterval) 执行一次）

### <span id="HEARTBEAT_MAX_FAILURES"><span id="spark.executor.heartbeat.maxFailures"> spark.executor.heartbeat.maxFailures { #sparkexecutorheartbeatmaxfailures }

`Executor` 在 [reportHeartBeat](#reportHeartBeat) 中使用配置属性 [spark.executor.heartbeat.maxFailures](../configuration-properties.md#spark.executor.heartbeat.maxFailures)。

## 日志 { #logging }

为 `org.apache.spark.executor.Executor` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.executor.Executor=ALL
```

参见[日志](../spark-logging.md)。
