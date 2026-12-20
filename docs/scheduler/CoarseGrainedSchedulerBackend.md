# CoarseGrainedSchedulerBackend { #coarsegrainedschedulerbackend }

`CoarseGrainedSchedulerBackend` 是[粗粒度调度器](#implementations)的基础 [SchedulerBackend](SchedulerBackend.md)。

`CoarseGrainedSchedulerBackend` 是一种 [ExecutorAllocationClient](../dynamic-allocation/ExecutorAllocationClient.md)。

`CoarseGrainedSchedulerBackend` 负责为 executor 向集群管理器申请资源，然后用这些 executor 在 [CoarseGrainedExecutorBackend](../executor/CoarseGrainedExecutorBackend.md) 上[启动任务](DriverEndpoint.md#launchTasks)。

`CoarseGrainedSchedulerBackend` 在 Spark 作业的整个运行期间都持有 executor，而不是每完成一个任务就释放 executor，再为每个新任务请求调度器启动新的 executor。

`CoarseGrainedSchedulerBackend` 会注册 [CoarseGrainedScheduler RPC 端点](#CoarseGrainedScheduler)，executor 通过它进行 RPC 通信。

!!! note
    **活跃 executor** 是指既没有[等待移除](#executorsPendingToRemove)、也没有[丢失](DriverEndpoint.md#executorsPendingLossReason)的 executor。

## 实现 { #implementations }

* `KubernetesClusterSchedulerBackend` ([Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesClusterSchedulerBackend))
* `MesosCoarseGrainedSchedulerBackend` (Spark on Mesos)
* `StandaloneSchedulerBackend` (Spark Standalone)
* `YarnSchedulerBackend` (Spark on YARN)

## 创建实例 { #creating-instance }

创建 `CoarseGrainedSchedulerBackend` 需要以下参数：

* <span id="scheduler"> [TaskSchedulerImpl](TaskSchedulerImpl.md)
* <span id="rpcEnv"> [RpcEnv](../rpc/RpcEnv.md)

## CoarseGrainedScheduler RPC 端点 { #driverEndpoint }

```scala
driverEndpoint: RpcEndpointRef
```

[创建](#creating-instance)时，`CoarseGrainedSchedulerBackend` 会注册一个名为 **CoarseGrainedScheduler** 的 [DriverEndpoint](DriverEndpoint.md) RPC 端点。

### 创建 DriverEndpoint { #createDriverEndpoint }

```scala
createDriverEndpoint(): DriverEndpoint
```

`createDriverEndpoint` 创建一个新的 [DriverEndpoint](DriverEndpoint.md)。

!!! note
    `createDriverEndpoint` 的作用是让各个 [CoarseGrainedSchedulerBackend 子类](#implementations)提供自己的定制实现：
    
    * `KubernetesClusterSchedulerBackend` ([Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesClusterSchedulerBackend/#createDriverEndpoint))
    * `StandaloneSchedulerBackend`

以下情况会使用 `createDriverEndpoint`：

* [创建](#creating-instance) `CoarseGrainedSchedulerBackend` 并[注册 CoarseGrainedScheduler RPC 端点](#driverEndpoint)时

## 最大并发任务数 { #maxNumConcurrentTasks }

??? note "SchedulerBackend"

    ```scala
    maxNumConcurrentTasks(
      rp: ResourceProfile): Int
    ```

    `maxNumConcurrentTasks` 是 [SchedulerBackend](SchedulerBackend.md#maxNumConcurrentTasks) 抽象的一部分。

`maxNumConcurrentTasks` 通过[可用 executor](#executorDataMap) 注册表，获取每个活跃 [executor](ExecutorData.md) 的可用 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md)、CPU 核总数和 [ExecutorResourceInfo](../stage-level-scheduling/ExecutorResourceInfo.md)。

最后，`maxNumConcurrentTasks` 根据可用的 executor 资源，为给定的 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md#id) [计算可用的并行槽位](TaskSchedulerImpl.md#calculateAvailableSlots)。

## <span id="totalRegisteredExecutors"> totalRegisteredExecutors 内部字段 { #totalregisteredexecutors-registry }

```scala
totalRegisteredExecutors: AtomicInteger
```

`totalRegisteredExecutors` 是一个内部字段，用于记录已注册 executor 的数量，类型为 Java [AtomicInteger]({{ java.api }}/java/util/concurrent/atomic/AtomicInteger.html)。

`totalRegisteredExecutors` 从 `0` 开始。

以下情况会递增 `totalRegisteredExecutors`：

* 请求 `DriverEndpoint` [处理 RegisterExecutor 消息](DriverEndpoint.md#RegisterExecutor)时

以下情况会递减 `totalRegisteredExecutors`：

* 请求 `DriverEndpoint` [移除 executor](DriverEndpoint.md#removeExecutor) 时

### <span id="sufficientResourcesRegistered"> 是否已注册足够的资源 { #sufficient-resources-registered }

```scala
sufficientResourcesRegistered(): Boolean
```

`sufficientResourcesRegistered` 为 `true`，应由[自定义的 CoarseGrainedSchedulerBackend](#implementations) 重写。

### <span id="minRegisteredRatio"><span id="_minRegisteredRatio"> 最小可用资源比例 { #minimum-resources-available-ratio }

```scala
minRegisteredRatio: Double
```

`minRegisteredRatio` 表示 `CoarseGrainedSchedulerBackend` 判断能否开始调度任务时，可用资源占预期资源总量的最低比例。

如果定义了配置属性 [spark.scheduler.minRegisteredResourcesRatio](../configuration-properties.md#spark.scheduler.minRegisteredResourcesRatio)，`minRegisteredRatio` 就使用它的值，否则默认为 `0.0`。

`minRegisteredRatio` 的取值范围为 `0.0` 到 `1.0`，包含两端。

以下情况会使用 `minRegisteredRatio`：

* 调用 `CoarseGrainedSchedulerBackend` 的 [isReady](#isReady) 时
* 调用 `StandaloneSchedulerBackend` 的 `sufficientResourcesRegistered` 时
* 调用 `KubernetesClusterSchedulerBackend` 的 `sufficientResourcesRegistered` 时
* 调用 `MesosCoarseGrainedSchedulerBackend` 的 `sufficientResourcesRegistered` 时
* 调用 `YarnSchedulerBackend` 的 `sufficientResourcesRegistered` 时

## <span id="executorDataMap"> 可用 Executor 注册表 { #available-executors-registry }

```scala
executorDataMap: HashMap[String, ExecutorData]
```

`CoarseGrainedSchedulerBackend` 使用注册表 `executorDataMap` 跟踪可用的 executor，该注册表按 executor ID 保存 [ExecutorData](ExecutorData.md)。

请求 `DriverEndpoint` 处理 [RegisterExecutor](DriverEndpoint.md#RegisterExecutor) 消息时，会添加一个新条目。

请求 `DriverEndpoint` 处理 [RemoveExecutor](DriverEndpoint.md#RemoveExecutor) 消息，或者[运行着一个或多个 executor 的远程主机断开连接](DriverEndpoint.md#onDisconnected)时，会移除相应条目。

## <span id="reviveThread"> 用于重新发起资源 offer 的消息调度服务 { #revive-messages-scheduler-service }

```scala
reviveThread: ScheduledExecutorService
```

[创建](#creating-instance)时，`CoarseGrainedSchedulerBackend` 会创建一个 Java [ScheduledExecutorService]({{ java.api }}/java/util/concurrent/ScheduledExecutorService.html)。

`DriverEndpoint` RPC 端点使用该 `ScheduledExecutorService` [定期发送 ReviveOffers 消息](DriverEndpoint.md#onStart)。

## <span id="maxRpcMessageSize"><span id="spark.rpc.message.maxSize"> RPC 消息大小上限 { #maximum-size-of-rpc-message }

`maxRpcMessageSize` 是配置属性 [spark.rpc.message.maxSize](../configuration-properties.md#spark.rpc.message.maxSize) 的值。

## <span id="makeOffers"> 在 Executor 上生成伪资源 offer { #making-fake-resource-offers-on-executors }

```scala
makeOffers(): Unit
makeOffers(
  executorId: String): Unit
```

`makeOffers` 从内部注册表 [executorDataMap](#executorDataMap) 中取出活跃的 executor，为每个 executor 创建一个 `WorkerOffer` 资源 offer，其中包含该 executor 的 ID、主机和空闲核数。

!!! caution

    生成资源 offer 时只考虑空闲核数，不考虑内存！为什么？！

然后，它请求 [`TaskSchedulerImpl` 处理这些资源 offer](TaskSchedulerImpl.md#resourceOffers)，得到一组 [TaskDescription](TaskDescription.md) 集合，再用它们[启动任务](DriverEndpoint.md#launchTasks)。

## <span id="getExecutorIds"> 获取 Executor ID { #getting-executor-ids }

调用时，`getExecutorIds` 只是返回内部注册表 [executorDataMap](#executorDataMap) 中的 executor ID。

!!! note

    [SparkContext 计算 executor ID](../SparkContext.md) 时会调用它。

## <span id="requestExecutors"> 申请 Executor { #requesting-executors }

```scala
requestExecutors(
  numAdditionalExecutors: Int): Boolean
```

`requestExecutors` 是一个“装饰器”方法，最终调用特定于集群的 [doRequestTotalExecutors](#doRequestTotalExecutors) 方法。如果请求得到确认，则返回 `true`，否则返回 `false`，默认假定请求未得到确认。

`requestExecutors` 方法是 [ExecutorAllocationClient](../dynamic-allocation/ExecutorAllocationClient.md#requestExecutors) 抽象的一部分。

调用时，日志中会依次出现以下 INFO 消息和 DEBUG 消息：

```text
Requesting [numAdditionalExecutors] additional executor(s) from the cluster manager
Number of pending executors is now [numPendingExecutors]
```

将输入的 `numAdditionalExecutors` 加到 numPendingExecutors 上。

`requestExecutors` 按当前的计算需求[向集群管理器申请 executor](#doRequestTotalExecutors)。“新的 executor 总数”等于内部的 numExistingExecutors 与 numPendingExecutors 之和，再减去等待移除的 executor 数。

如果 `numAdditionalExecutors` 为负数，会抛出 `IllegalArgumentException`：

```text
Attempted to request a negative number of additional executor(s) [numAdditionalExecutors] from the cluster manager. Please specify a positive number!
```

!!! note

    这是一个 final 方法，其他调度后端无法进一步定制。

!!! note

    该方法是一个同步块，会把多个并发请求串行处理，即逐个处理。

## <span id="requestTotalExecutors"> 申请确切数量的 Executor { #requesting-exact-number-of-executors }

```scala
requestTotalExecutors(
  numExecutors: Int,
  localityAwareTasks: Int,
  hostToLocalTaskCount: Map[String, Int]): Boolean
```

`requestTotalExecutors` 是一个“装饰器”方法，最终调用特定于集群的 [doRequestTotalExecutors](#doRequestTotalExecutors) 方法。如果请求得到确认，则返回 `true`，否则返回 `false`，默认假定请求未得到确认。

`requestTotalExecutors` 是 [ExecutorAllocationClient](../dynamic-allocation/ExecutorAllocationClient.md#requestTotalExecutors) 抽象的一部分。

它设置内部字段 localityAwareTasks 和内部注册表 hostToLocalTaskCount，然后计算确切的 executor 数量：输入的 `numExecutors` 加上等待移除的 executor 数，再减去已分配的 executor 数。

如果 `numExecutors` 为负数，会抛出 `IllegalArgumentException`：

```text
Attempted to request a negative number of executor(s) [numExecutors] from the cluster manager. Please specify a positive number!
```

!!! note

    这是一个 final 方法，其他调度后端无法进一步定制。

!!! note

    该方法是一个同步块，会把多个并发请求串行处理，即逐个处理。

## <span id="defaultParallelism"> 获取默认并行度 { #finding-default-level-of-parallelism }

```scala
defaultParallelism(): Int
```

`defaultParallelism` 是 [SchedulerBackend](SchedulerBackend.md#defaultParallelism) 抽象的一部分。

如果定义了配置属性 [spark.default.parallelism](../configuration-properties.md#spark.default.parallelism)，`defaultParallelism` 就取它的值。

否则，`defaultParallelism` 取 [totalCoreCount](#totalCoreCount) 和 `2` 中的较大值。

## <span id="killTask"> 杀死任务 { #killing-task }

```scala
killTask(
  taskId: Long,
  executorId: String,
  interruptThread: Boolean): Unit
```

`killTask` 是 [SchedulerBackend](SchedulerBackend.md#killTask) 抽象的一部分。

`killTask` 只是向 [driverEndpoint](#driverEndpoint) 发送一条 [KillTask](DriverEndpoint.md#KillTask) 消息。

## <span id="stopExecutors"> 停止所有 Executor { #stopping-all-executors }

如果 [driverEndpoint](#driverEndpoint) 已经初始化，`stopExecutors` 会向它发送一条阻塞的 StopExecutors 消息。

!!! note

    只有在 `CoarseGrainedSchedulerBackend` [停止](#stop)过程中才会调用它。

日志中会出现以下 INFO 消息：

```text
Shutting down all executors
```

## <span id="reset"> 重置状态 { #reset-state }

`reset` 重置内部状态：

1. 把 numPendingExecutors 设为 0
2. 清空 `executorsPendingToRemove`
3. 针对内部 `executorDataMap` 中的每个 executor，向 [driverEndpoint](#driverEndpoint) 发送一条阻塞的 RemoveExecutor 消息，告知该端点 executor 的丢失原因为 `SlaveLost`，具体消息如下：

    ```
    Stale executor after cluster manager re-registered.
    ```

`reset` 方法定义在 `CoarseGrainedSchedulerBackend` 中，但只有 YarnSchedulerBackend 使用并重写它。

## <span id="removeExecutor"> 移除 Executor { #remove-executor }

```scala
removeExecutor(executorId: String, reason: ExecutorLossReason)
```

`removeExecutor` 向 [driverEndpoint](#driverEndpoint) 发送一条阻塞的 RemoveExecutor 消息。

!!! note

    子类 SparkDeploySchedulerBackend、CoarseMesosSchedulerBackend 和 YarnSchedulerBackend 会调用它。

## <span id="CoarseGrainedScheduler"> CoarseGrainedScheduler RPC 端点 { #coarsegrainedscheduler-rpc-endpoint }

[CoarseGrainedSchedulerBackend 启动](#start)时，会注册 *CoarseGrainedScheduler* RPC 端点，作为 driver 的通信端点。

`driverEndpoint` 是一个 [DriverEndpoint](DriverEndpoint.md)。

!!! note
    `CoarseGrainedSchedulerBackend` 是在[创建 SparkContext](../SparkContext.md#createTaskScheduler) 的过程中创建的，而 SparkContext 运行在 [Spark driver](../driver.md) 中。这至少部分解释了 `driverEndpoint` 这个名字的由来。

内部称之为 *standalone 调度器的 driver 端点*。

它跟踪：

它使用由单个守护线程组成的线程池 `driver-revive-thread` 来……FIXME

!!! caution

    FIXME `driverEndpoint.asInstanceOf[NettyRpcEndpointRef].toURI` 可能存在问题：`spark://` 前缀会重复。

## <span id="start"> 启动 CoarseGrainedSchedulerBackend { #starting-coarsegrainedschedulerbackend }

```scala
start(): Unit
```

`start` 是 [SchedulerBackend](SchedulerBackend.md#start) 抽象的一部分。

`start` 取出所有以 ``spark.`` 为前缀的属性，并注册由 [DriverEndpoint ThreadSafeRpcEndpoint](DriverEndpoint.md) 支持的 [`CoarseGrainedScheduler` RPC 端点](#driverEndpoint)。

![CoarseGrainedScheduler 端点](../images/CoarseGrainedScheduler-rpc-endpoint.png)

!!! note

    `start` 通过 [TaskSchedulerImpl](#scheduler) 访问当前的 [SparkContext](../SparkContext.md)，进而访问 [SparkConf](../SparkConf.md)。

!!! note

    `start` 使用[创建 `CoarseGrainedSchedulerBackend`](#creating-instance) 时传入的 [RpcEnv](#rpcEnv)。

## <span id="isReady"> 检查是否有足够的计算资源或等待时间是否已过 { #checking-if-sufficient-compute-resources-available-or-waiting-time-passedmethod }

```scala
isReady(): Boolean
```

`isReady` 是 [SchedulerBackend](SchedulerBackend.md#isReady) 抽象的一部分。

`isReady` 用于推迟任务启动，直到[有足够的可用资源](#sufficientResourcesRegistered)，或者经过了 spark.scheduler.maxRegisteredResourcesWaitingTime 指定的时间。

在内部，`isReady` [检查是否有足够的可用资源](#sufficientResourcesRegistered)。

!!! note

    [sufficientResourcesRegistered](#sufficientResourcesRegistered) 默认认为可用资源充足。

如果[资源可用](#sufficientResourcesRegistered)，日志中会出现以下 INFO 消息，`isReady` 返回 true。

```text
SchedulerBackend is ready for scheduling beginning after reached minRegisteredResourcesRatio: [minRegisteredRatio]
```

如果可用资源仍然不足，即上述条件不成立，`isReady` 会检查自启动以来经过的时间是否已超过 spark.scheduler.maxRegisteredResourcesWaitingTime。这样即使尚未达到 [minRegisteredRatio](#minRegisteredRatio)，也可以启动任务。

日志中会出现以下 INFO 消息，`isReady` 返回 true。

```text
SchedulerBackend is ready for scheduling beginning after waiting maxRegisteredResourcesWaitingTime: [maxRegisteredWaitingTimeMs](ms)
```

否则，如果[可用资源不足](#sufficientResourcesRegistered)且 spark.scheduler.maxRegisteredResourcesWaitingTime 指定的时间尚未过去，`isReady` 返回 false。

## <span id="reviveOffers"> 重新发起资源 offer { #reviving-resource-offers }

```scala
reviveOffers(): Unit
```

`reviveOffers` 是 [SchedulerBackend](SchedulerBackend.md#reviveOffers) 抽象的一部分。

`reviveOffers` 只是向 [CoarseGrainedSchedulerBackend RPC 端点](#driverEndpoint)发送一条 [ReviveOffers](DriverEndpoint.md#ReviveOffers) 消息。

![CoarseGrainedExecutorBackend 重新发起资源 offer](../images/CoarseGrainedExecutorBackend-reviveOffers.png)

## <span id="stop"> 停止 SchedulerBackend { #stopping-schedulerbackend }

```scala
stop(): Unit
```

`stop` 是 [SchedulerBackend](SchedulerBackend.md#stop) 抽象的一部分。

`stop` [停止所有 executor](#stopExecutors)，并通过发送阻塞的 [StopDriver](DriverEndpoint.md#StopDriver) 消息停止 [`CoarseGrainedScheduler` RPC 端点](#driverEndpoint)。

发生任何 `Exception` 时，`stop` 会报告一个带有以下消息的 `SparkException`：

```text
Error stopping standalone scheduler's driver endpoint
```

## <span id="createDriverEndpointRef"> createDriverEndpointRef { #createdriverendpointref }

```scala
createDriverEndpointRef(
  properties: ArrayBuffer[(String, String)]): RpcEndpointRef
```

`createDriverEndpointRef` [创建 DriverEndpoint](#createDriverEndpoint)，并以 *CoarseGrainedScheduler* 为名[注册它](../rpc/index.md)。

调用 `CoarseGrainedSchedulerBackend` 的 [start](#start) 时会使用 `createDriverEndpointRef`。

## <span id="isExecutorActive"> 检查 Executor 是否活跃 { #checking-whether-executor-is-active }

```scala
isExecutorActive(
  id: String): Boolean
```

`isExecutorActive` 是 [ExecutorAllocationClient](../dynamic-allocation/ExecutorAllocationClient.md#isExecutorActive) 抽象的一部分。

`isExecutorActive`……FIXME

## <span id="doRequestTotalExecutors"> 向集群管理器申请 Executor { #requesting-executors-from-cluster-manager }

```scala
doRequestTotalExecutors(
  requestedTotal: Int): Future[Boolean]
```

`doRequestTotalExecutors` 返回一个值为 `false` 的已完成 `Future`。

以下情况会使用 `doRequestTotalExecutors`：

* 调用 `CoarseGrainedSchedulerBackend` 的 [requestExecutors](#requestExecutors)、[requestTotalExecutors](#requestTotalExecutors) 和 [killExecutors](#killExecutors) 时

## 日志 { #logging }

为 `org.apache.spark.scheduler.cluster.CoarseGrainedSchedulerBackend` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.scheduler.cluster.CoarseGrainedSchedulerBackend=ALL
```

参见[日志](../spark-logging.md)。

<!---
## Review Me
## Internal Properties

<table markdown="1">
<tr markdown="1">
<th markdown="span">Name</th>
<th markdown="span">Initial Value</th>
<th markdown="span">Description</th>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="currentExecutorIdCounter"></span> `currentExecutorIdCounter`

</td>
<td markdown="block">

</td>
<td markdown="block">

The last (highest) identifier of all allocated executors.

Used exclusively in `YarnSchedulerEndpoint` to respond to `RetrieveLastAllocatedExecutorId` message.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="createTime"></span> `createTime`

</td>
<td markdown="block">

Current time

</td>
<td markdown="block">

The time [`CoarseGrainedSchedulerBackend` was created](#creating-instance).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="defaultAskTimeout"></span> `defaultAskTimeout`

</td>
<td markdown="block">

[spark.rpc.askTimeout](../rpc/index.md) or [spark.network.timeout](../rpc/index.md) or `120s`

</td>
<td markdown="block">

Default timeout for blocking RPC messages (_aka_ ask messages).

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="driverEndpoint"></span> `driverEndpoint`

</td>
<td markdown="block">

(uninitialized)

</td>
<td markdown="block">

[RPC endpoint reference](../rpc/RpcEndpointRef.md) to `CoarseGrainedScheduler` RPC endpoint (with [DriverEndpoint](DriverEndpoint.md) as the message handler).

Initialized when `CoarseGrainedSchedulerBackend` [starts](#start).

Used when `CoarseGrainedSchedulerBackend` executes the following (asynchronously, i.e. on a separate thread):

* killExecutorsOnHost
* [killTask](#killTask)
* [removeExecutor](#removeExecutor)
* [reviveOffers](#reviveOffers)
* [stop](#stop)
* [stopExecutors](#stopExecutors)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="executorsPendingToRemove"></span> `executorsPendingToRemove`

</td>
<td markdown="block">

empty

</td>
<td markdown="block">

Executors marked as removed but the confirmation from a cluster manager has not arrived yet.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="hostToLocalTaskCount"></span> `hostToLocalTaskCount`

</td>
<td markdown="block">

empty

</td>
<td markdown="block">

Registry of hostnames and possible number of task running on them.

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="localityAwareTasks"></span> `localityAwareTasks`

</td>
<td markdown="block">

`0`

</td>
<td markdown="block">

Number of pending tasks...FIXME

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="maxRegisteredWaitingTimeMs"></span> `maxRegisteredWaitingTimeMs`

</td>
<td markdown="block">

spark.scheduler.maxRegisteredResourcesWaitingTime

</td>
<td markdown="block">

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="numPendingExecutors"></span> `numPendingExecutors`

</td>
<td markdown="block">

`0`

</td>
<td markdown="block">

</td>
</tr>
<tr markdown="1">
<td markdown="block">

<span id="totalCoreCount"></span> `totalCoreCount`

</td>
<td markdown="block">

`0`

</td>
<td markdown="block">

Total number of CPU cores, i.e. the sum of all the cores on all executors.

</td>
</tr>
</table>

-->
