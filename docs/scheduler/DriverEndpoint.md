# DriverEndpoint { #driverendpoint }

`DriverEndpoint` 是一种 [ThreadSafeRpcEndpoint](../rpc/RpcEndpoint.md#ThreadSafeRpcEndpoint)，作为[消息处理器](#messages)，供 [CoarseGrainedSchedulerBackend](CoarseGrainedSchedulerBackend.md) 与 [CoarseGrainedExecutorBackend](../executor/CoarseGrainedExecutorBackend.md) 通信。

![CoarseGrainedSchedulerBackend 使用 DriverEndpoint 与 CoarseGrainedExecutorBackend 通信](../images/CoarseGrainedSchedulerBackend-DriverEndpoint-CoarseGrainedExecutorBackend.png)

[CoarseGrainedSchedulerBackend](CoarseGrainedSchedulerBackend.md) 以 [CoarseGrainedScheduler](CoarseGrainedSchedulerBackend.md#driverEndpoint) 为名注册 `DriverEndpoint`。

`DriverEndpoint` 使用内部注册表 [executorDataMap](CoarseGrainedSchedulerBackend.md#executorDataMap)，其中记录了所有[已向 driver 注册的 executor](../executor/CoarseGrainedExecutorBackend.md#onStart)。executor 通过发送 [RegisterExecutor](#RegisterExecutor) 消息表明自己要注册。

![Executor 注册（RegisterExecutor RPC 消息流程）](../images/CoarseGrainedSchedulerBackend-RegisterExecutor-event.png)

## 创建实例 { #creating-instance }

创建 `DriverEndpoint` 不需要参数。

以下情况会创建 `DriverEndpoint`：

* [创建](CoarseGrainedSchedulerBackend.md#createDriverEndpoint) `CoarseGrainedSchedulerBackend` 并注册 [CoarseGrainedScheduler RPC 端点](CoarseGrainedSchedulerBackend.md#driverEndpoint)时

## <span id="logUrlHandler"> ExecutorLogUrlHandler { #executorlogurlhandler }

```scala
logUrlHandler: ExecutorLogUrlHandler
```

[创建](#creating-instance)时，`DriverEndpoint` 会根据配置属性 [spark.ui.custom.executor.log.url](../webui/configuration-properties.md#CUSTOM_EXECUTOR_LOG_URL) 创建一个 [ExecutorLogUrlHandler](../executor/ExecutorLogUrlHandler.md)。

请求 `DriverEndpoint` 处理 [RegisterExecutor](#RegisterExecutor) 消息时，它会使用该 `ExecutorLogUrlHandler` 创建 [ExecutorData](ExecutorData.md)。

## 启动 DriverEndpoint { #onStart }

??? note "RpcEndpoint"

    ```scala
    onStart(): Unit
    ```

    `onStart` 是 [RpcEndpoint](../rpc/RpcEndpoint.md#onStart) 抽象的一部分。

`onStart` 请求[用于重新发起资源 offer 的消息调度服务](CoarseGrainedSchedulerBackend.md#reviveThread)安排一项周期性操作，按 **重新发起资源 offer 的时间间隔** 发送 [ReviveOffers](#ReviveOffers) 消息。该间隔由配置属性 [spark.scheduler.revive.interval](../configuration-properties.md#spark.scheduler.revive.interval) 决定。

## 启动任务 { #makeOffers }

有两个用于启动任务的 `makeOffers` 方法，区别在于它们处理的[活跃 executor](CoarseGrainedSchedulerBackend.md#isExecutorActive) 的数量，这些 executor 来自注册表 [executorDataMap](#executorDataMap)：

* [所有活跃 executor](#on-all-active-executors)
* [单个 executor](#on-single-executor)

### 在所有活跃 Executor 上 { #on-all-active-executors }

```scala
makeOffers(): Unit
```

`makeOffers` 为注册表 [executorDataMap](#executorDataMap) 中的每个[活跃 executor](CoarseGrainedSchedulerBackend.md#isExecutorActive) [构建 WorkerOffer](#buildWorkerOffer)，并请求 [TaskSchedulerImpl](CoarseGrainedSchedulerBackend.md#scheduler) [根据可用的资源 offer 生成任务](TaskSchedulerImpl.md#resourceOffers)，即创建 [TaskDescription](TaskDescription.md)。

如果有要启动的任务，即 `TaskDescription`，`makeOffers` 就[启动它们](#launchTasks)。

---

以下情况会使用 `makeOffers`：

* `DriverEndpoint` 处理 [ReviveOffers](#ReviveOffers) 消息时

### 在单个 Executor 上 { #on-single-executor }

```scala
makeOffers(
  executorId: String): Unit
```

!!! note
    这个 `makeOffers` 与[针对所有活跃 executor 的 makeOffers](#makeOffers) 逻辑相同，只处理指定的一个 executor。

---

以下情况会使用 `makeOffers`：

* `DriverEndpoint` 处理 [StatusUpdate](#StatusUpdate) 和 [LaunchedExecutor](#LaunchedExecutor) 消息时

### 启动任务 { #launchTasks }

```scala
launchTasks(
  tasks: Seq[Seq[TaskDescription]]): Unit
```

!!! note
    在输入的 `tasks` 集合中，每个 executor 对应一个或多个 [TaskDescription](TaskDescription.md)。按 executor 划分任务对 `launchTasks` 没有用处，所以它直接把输入的数据结构展平。

对给定 `tasks` 集合中的每个 [TaskDescription](TaskDescription.md)，`launchTasks` 会[对其编码](TaskDescription.md#encode)，并确保编码后的任务大小低于[允许的消息大小](CoarseGrainedSchedulerBackend.md#maxRpcMessageSize)。

`launchTasks` 在内部注册表 [executorDataMap](CoarseGrainedSchedulerBackend.md#executorDataMap) 中查找负责执行该任务的 executor 对应的 `ExecutorData`，并根据配置属性 [spark.task.cpus](../configuration-properties.md#spark.task.cpus) 减少该 executor 的空闲核数。

!!! note
    Spark 的调度只依赖核数而不依赖内存，也就是说，Spark 在一个 executor 上能运行的任务数只受可用核数限制。不过，提交 Spark 应用程序执行时，可以显式指定 executor 的内存和核数这两种资源。监控内存并在使用量超出分配量时采取措施，是集群管理器的职责。

`launchTasks` 会记录如下 DEBUG 日志：

```text
Launching task [taskId] on executor id: [executorId] hostname: [executorHost].
```

最后，`launchTasks` 把序列化后的任务发送给 executor，即向该 executor 的 RPC 端点发送一条 [LaunchTask](../executor/CoarseGrainedExecutorBackend.md#LaunchTask) 消息，序列化后的任务包装在 `SerializableBuffer` 中。

!!! note
    在任务的生命周期中，driver 正是在这一步将序列化后的任务发送给负责执行该任务的 executor。

### <span id="launchTasks-exceeds-max-allowed"> 任务超出允许的大小 { #task-exceeds-allowed-size }

如果序列化后的 `TaskDescription` 的大小达到或超过 [RPC 消息大小上限](CoarseGrainedSchedulerBackend.md#maxRpcMessageSize)，`launchTasks` 会在注册表 [taskIdToTaskSetManager](TaskSchedulerImpl.md#taskIdToTaskSetManager) 中查找该 `TaskDescription` 对应的 [TaskSetManager](TaskSetManager.md)，并[中止该 TaskSetManager](TaskSetManager.md#abort)，同时给出以下消息：

```text
Serialized task [id]:[index] was [limit] bytes, which exceeds max allowed: spark.rpc.message.maxSize ([maxRpcMessageSize] bytes). Consider increasing spark.rpc.message.maxSize or using broadcast variables for large values.
```

## 消息 { #messages }

### <span id="KillExecutorsOnHost"> KillExecutorsOnHost { #killexecutorsonhost }

请求 `CoarseGrainedSchedulerBackend` [杀死某个节点上的所有 executor](CoarseGrainedSchedulerBackend.md#killExecutorsOnHost) 时发送

### <span id="KillTask"> KillTask { #killtask }

请求 `CoarseGrainedSchedulerBackend` [杀死任务](CoarseGrainedSchedulerBackend.md#killTask)时发送。

```scala
KillTask(
  taskId: Long,
  executor: String,
  interruptThread: Boolean)
```

`CoarseGrainedSchedulerBackend` [杀死任务](CoarseGrainedSchedulerBackend.md#killTask)时会发送 `KillTask`。

收到 `KillTask` 时，`DriverEndpoint` 在注册表 [executorDataMap](CoarseGrainedSchedulerBackend.md#executorDataMap) 中查找 `executor`。

如果找到，`DriverEndpoint` 会通过该 executor 为 `CoarseGrainedExecutorBackend` 注册的 RPC 端点，[把消息转发给它](../executor/CoarseGrainedExecutorBackend.md#KillTask)。

否则，日志中会出现以下 WARN 消息：

```text
Attempted to kill task [taskId] for unknown executor [executor].
```

### <span id="LaunchedExecutor"> LaunchedExecutor { #launchedexecutor }

### <span id="RegisterExecutor"> RegisterExecutor { #registerexecutor }

`CoarseGrainedExecutorBackend` [向 driver 注册](../executor/CoarseGrainedExecutorBackend.md#onStart)时发送

```scala
RegisterExecutor(
  executorId: String,
  executorRef: RpcEndpointRef,
  hostname: String,
  cores: Int,
  logUrls: Map[String, String])
```

请求 `CoarseGrainedExecutorBackend` RPC 端点[启动](../executor/CoarseGrainedExecutorBackend.md#onStart)时，会发送 `RegisterExecutor`。

![Executor 注册（RegisterExecutor RPC 消息流程）](../images/CoarseGrainedSchedulerBackend-RegisterExecutor-event.png)

收到该消息时，`DriverEndpoint` 会确认没有[其他 executor](CoarseGrainedSchedulerBackend.md#executorDataMap) 使用传入的 `executorId` 注册，并且输入的 `hostname` 没有被[列入黑名单](TaskSchedulerImpl.md#nodeBlacklist)。

如果这些条件都满足，日志中会出现以下 INFO 消息：

```text
Registered executor [executorRef] ([address]) with ID [executorId]
```

`DriverEndpoint` 会更新以下状态：

* 在 [addressToExecutorId](#addressToExecutorId) 中注册 `executorId`
* 把 `cores` 加到 [totalCoreCount](CoarseGrainedSchedulerBackend.md#totalCoreCount) 上
* 递增 [totalRegisteredExecutors](CoarseGrainedSchedulerBackend.md#totalRegisteredExecutors)
* 为 `executorId` 创建 `ExecutorData`，并注册到 [executorDataMap](CoarseGrainedSchedulerBackend.md#executorDataMap) 中
* 如果输入的 `executorId` 大于当前值，就更新 [currentExecutorIdCounter](CoarseGrainedSchedulerBackend.md#currentExecutorIdCounter)。

如果 [numPendingExecutors](CoarseGrainedSchedulerBackend.md#numPendingExecutors) 大于 `0`，日志中会出现以下 DEBUG 消息，并且 DriverEndpoint 会递减 `numPendingExecutors`。

```text
Decremented number of pending executors ([numPendingExecutors] left)
```

`DriverEndpoint` 回发一条 [RegisteredExecutor](../executor/CoarseGrainedExecutorBackend.md#RegisteredExecutor) 消息，确认该 executor 已成功注册。

`DriverEndpoint` 回复 `true`，以确认收到该消息。

然后，`DriverEndpoint` 向 [LiveListenerBus](LiveListenerBus.md) 发布 [SparkListenerExecutorAdded](../SparkListener.md#SparkListenerExecutorAdded) 事件，通知监听器有新的 executor 加入。

最后，`DriverEndpoint` [生成 executor 资源 offer，以便启动任务](#makeOffers)。

但如果已有其他 executor 使用传入的 `executorId` 注册，`DriverEndpoint` 会回发一条 [RegisterExecutorFailed](../executor/CoarseGrainedExecutorBackend.md#RegisterExecutorFailed) 消息，原因如下：

```text
Duplicate executor ID: [executorId]
```

但如果输入的 `hostname` 被[列入黑名单](TaskSchedulerImpl.md#nodeBlacklist)，日志中会出现以下 INFO 消息：

```text
Rejecting [executorId] as it has been blacklisted.
```

`DriverEndpoint` 会回发一条 [RegisterExecutorFailed](../executor/CoarseGrainedExecutorBackend.md#RegisterExecutorFailed) 消息，原因如下：

```text
Executor is blacklisted: [executorId]
```

### <span id="RemoveExecutor"> RemoveExecutor { #removeexecutor }

### <span id="RemoveWorker"> RemoveWorker { #removeworker }

### <span id="RetrieveSparkAppConfig"> RetrieveSparkAppConfig { #retrievesparkappconfig }

```scala
RetrieveSparkAppConfig(
  resourceProfileId: Int)
```

以下情况会发布：

* [启动](../executor/CoarseGrainedExecutorBackend.md#run) `CoarseGrainedExecutorBackend` 独立应用程序时

[收到](#receiveAndReply)该消息时，`DriverEndpoint` 回复一条 `SparkAppConfig` 消息，其中包含：

1. 以 `spark` 为前缀的配置属性
1. IO 加密密钥
1. 委托令牌
1. [默认资源配置](../stage-level-scheduling/ResourceProfile.md#getOrCreateDefaultProfile)

### <span id="ReviveOffers"> ReviveOffers { #reviveoffers }

以下情况会发布：

* 请求 `DriverEndpoint` [启动](#onStart)后立即开始，按 [spark.scheduler.revive.interval](../configuration-properties.md#spark.scheduler.revive.interval) 指定的间隔定期发布
* 请求 `CoarseGrainedSchedulerBackend` [重新发起资源 offer](CoarseGrainedSchedulerBackend.md#reviveOffers) 时

[收到](#receive)该消息时，`DriverEndpoint` [生成 executor 资源 offer](#makeOffers)。

### <span id="StatusUpdate"> StatusUpdate { #statusupdate }

`CoarseGrainedExecutorBackend` [向 driver 发送任务状态更新](../executor/CoarseGrainedExecutorBackend.md#statusUpdate)时发送

```scala
StatusUpdate(
  executorId: String,
  taskId: Long,
  state: TaskState,
  data: SerializableBuffer)
```

`CoarseGrainedExecutorBackend` 通过发送 `StatusUpdate` [向 driver 报告任务状态更新](../executor/CoarseGrainedExecutorBackend.md#statusUpdate)。

收到 `StatusUpdate` 时，DriverEndpoint 请求 [TaskSchedulerImpl](CoarseGrainedSchedulerBackend.md#scheduler) [处理任务状态更新](TaskSchedulerImpl.md#statusUpdate)。

如果[任务已结束](Task.md#TaskState)，`DriverEndpoint` 会更新 [executorDataMap](CoarseGrainedSchedulerBackend.md#executorDataMap) 中对应 executor 的可用核数。

DriverEndpoint [只为该 executor 生成资源 offer](#makeOffers)。

如果 `DriverEndpoint` 在 [executorDataMap](CoarseGrainedSchedulerBackend.md#executorDataMap) 中找不到该 executor，日志中会出现以下 WARN 消息：

```text
Ignored task status update ([taskId] state [state]) from unknown executor with ID [executorId]
```

### <span id="StopDriver"> StopDriver { #stopdriver }

### <span id="StopExecutors"> StopExecutors { #stopexecutors }

`StopExecutors` 是需要回复的阻塞消息。收到该消息时，日志中会出现以下 INFO 消息：

```text
Asking each executor to shut down
```

然后，DriverEndpoint 向 `executorDataMap` 中每个已注册的 executor 发送一条 [StopExecutor](../executor/CoarseGrainedExecutorBackend.md#StopExecutor) 消息。

### <span id="UpdateDelegationTokens"> UpdateDelegationTokens { #updatedelegationtokens }

## <span id="removeExecutor"> 移除 Executor { #removing-executor }

```scala
removeExecutor(
  executorId: String,
  reason: ExecutorLossReason): Unit
```

执行 `removeExecutor` 时，日志中会出现以下 DEBUG 消息：

```text
Asked to remove executor [executorId] with reason [reason]
```

然后，`removeExecutor` 尝试在内部注册表 [executorDataMap](CoarseGrainedSchedulerBackend.md#executorDataMap) 中查找 `executorId` 对应的 executor。

如果找到该 executor，`removeExecutor` 会把它从以下注册表中移除：

* [addressToExecutorId](#addressToExecutorId)
* [executorDataMap](CoarseGrainedSchedulerBackend.md#executorDataMap)
* <<executorsPendingLossReason, executorsPendingLossReason>>
* [executorsPendingToRemove](CoarseGrainedSchedulerBackend.md#executorsPendingToRemove)

`removeExecutor` 会递减：

* [totalCoreCount](CoarseGrainedSchedulerBackend.md#totalCoreCount)，减去该 executor 的 `totalCores`
* [totalRegisteredExecutors](CoarseGrainedSchedulerBackend.md#totalRegisteredExecutors)

最后，`removeExecutor` 通知 `TaskSchedulerImpl` [executor 已丢失](TaskSchedulerImpl.md#executorLost)。

`removeExecutor` 向 [LiveListenerBus](LiveListenerBus.md) 发布 `executorId` 对应 executor 的 [SparkListenerExecutorRemoved](../SparkListener.md#SparkListenerExecutorRemoved)。

但如果找不到 `executorId` 对应的 executor，`removeExecutor` 会[请求 `BlockManagerMaster` 异步移除该 executor](../storage/BlockManagerMaster.md#removeExecutorAsync)。

!!! note
    `removeExecutor` 通过 `SparkEnv` [访问当前的 `BlockManager`](../SparkEnv.md#blockManager)，再访问 [BlockManagerMaster](../storage/BlockManager.md#master)。

日志中会出现以下 INFO 消息：

```text
Asked to remove non-existent executor [executorId]
```

`DriverEndpoint` 处理 [RemoveExecutor](#RemoveExecutor) 消息，以及[与 executor 的远程 RPC 端点断开连接](#onDisconnected)时，会使用 `removeExecutor`。

## <span id="removeWorker"> 移除 Worker { #removing-worker }

```scala
removeWorker(
  workerId: String,
  host: String,
  message: String): Unit
```

`removeWorker` 会记录如下 DEBUG 日志：

```text
Asked to remove worker [workerId] with reason [message]
```

最后，`removeWorker` 只是调用 [TaskSchedulerImpl](CoarseGrainedSchedulerBackend.md#scheduler) 的 [workerRemoved](TaskSchedulerImpl.md#workerRemoved)。

请求 `DriverEndpoint` 处理 [RemoveWorker](#RemoveWorker) 事件时会使用 `removeWorker`。

## <span id="receive"> 处理单向消息 { #processing-one-way-messages }

```scala
receive: PartialFunction[Any, Unit]
```

`receive` 是 [RpcEndpoint](../rpc/RpcEndpoint.md#receive) 抽象的一部分。

`receive`……FIXME

## <span id="receiveAndReply"> 处理双向消息 { #processing-two-way-messages }

```scala
receiveAndReply(
  context: RpcCallContext): PartialFunction[Any, Unit]
```

`receiveAndReply` 是 [RpcEndpoint](../rpc/RpcEndpoint.md#receiveAndReply) 抽象的一部分。

`receiveAndReply`……FIXME

## <span id="onDisconnected"> onDisconnected 回调 { #ondisconnected-callback }

`onDisconnected` 从内部注册表 [addressToExecutorId](#addressToExecutorId) 中移除该 worker，这实际上就是把该 worker 从集群中移除。

`onDisconnected` [移除 executor](#removeExecutor)，移除原因为 `SlaveLost`，并附带以下消息：

```text
Remote RPC client disassociated. Likely due to containers exceeding thresholds, or network issues. Check driver logs for WARN messages.
```

## <span id="addressToExecutorId"> 按 RpcAddress 索引的 Executor 注册表 { #executors-by-rpcaddress-registry }

```scala
addressToExecutorId: Map[RpcAddress, String]
```

各 executor 的地址，包括主机和端口。

executor 连接并注册自己时设置。

## <span id="disableExecutor"> 禁用 Executor { #disabling-executor }

```scala
disableExecutor(
  executorId: String): Boolean
```

`disableExecutor` [检查该 executor 是否活跃](#isExecutorActive)：

* 如果活跃，`disableExecutor` 会把该 executor 添加到注册表 [executorsPendingLossReason](CoarseGrainedSchedulerBackend.md#executorsPendingLossReason) 中
* 否则，`disableExecutor` 检查它是否已添加到注册表 [executorsPendingToRemove](CoarseGrainedSchedulerBackend.md#executorsPendingToRemove) 中

`disableExecutor` 判断是否确实需要禁用该 executor，条件是它处于活跃状态，或者已列入注册表 [executorsPendingToRemove](CoarseGrainedSchedulerBackend.md#executorsPendingToRemove) 中。

如果需要禁用该 executor，`disableExecutor` 会记录如下 INFO 日志，并通知 [TaskSchedulerImpl](CoarseGrainedSchedulerBackend.md#scheduler) [executor 已丢失](TaskSchedulerImpl.md#executorLost)。

```text
Disabling executor [executorId].
```

如果需要禁用该 executor，`disableExecutor` 返回 `true`，否则返回 `false`。

以下情况会使用 `disableExecutor`：

* 请求 `KubernetesDriverEndpoint` 处理 `onDisconnected` 事件时
* 请求 `YarnDriverEndpoint` 处理 `onDisconnected` 事件时

## 日志 { #logging }

为 `org.apache.spark.scheduler.cluster.CoarseGrainedSchedulerBackend.DriverEndpoint` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.scheduler.cluster.CoarseGrainedSchedulerBackend.DriverEndpoint=ALL
```

参见[日志](../spark-logging.md)。