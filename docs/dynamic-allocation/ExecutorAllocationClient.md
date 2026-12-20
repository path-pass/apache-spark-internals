# ExecutorAllocationClient { #executorallocationclient }

`ExecutorAllocationClient` 是对[调度器](#implementations)的[抽象](#contract)，这些调度器能与集群管理器通信，以申请或杀死 executor。

## 契约 { #contract }

### <span id="getExecutorIds"> 活跃的 Executor ID { #active-executor-ids }

```scala
getExecutorIds(): Seq[String]
```

以下情况会使用：

* 从 `SparkContext` 获取[活跃的 executor](../SparkContext.md#getExecutorIds) 时

### <span id="isExecutorActive"> isExecutorActive { #isexecutoractive }

```scala
isExecutorActive(
  id: String): Boolean
```

给定的 executor（按 ID）是否处于活跃状态（可以用来执行任务）

以下情况会使用：

* FIXME

### <span id="killExecutors"> 杀死 Executor { #killing-executors }

```scala
killExecutors(
  executorIds: Seq[String],
  adjustTargetNumExecutors: Boolean,
  countFailures: Boolean,
  force: Boolean = false): Seq[String]
```

请求集群管理器杀死给定的 executor。如果集群管理器已确认该请求，则返回 `true`，否则返回 `false`。

以下情况会使用：

* 请求 `ExecutorAllocationClient` [杀死某个 executor](#killExecutor) 时
* 调用 `ExecutorAllocationManager` 的 [removeExecutors](ExecutorAllocationManager.md#removeExecutors) 时
* 请求 `SparkContext` [杀死 executor](../SparkContext.md#killExecutors) 以及调用其 [killAndReplaceExecutor](../SparkContext.md#killAndReplaceExecutor) 时
* 请求 `BlacklistTracker` [杀死某个 executor](../scheduler/BlacklistTracker.md#killExecutor) 时
* 请求 `DriverEndpoint` [处理 KillExecutorsOnHost 消息](../scheduler/DriverEndpoint.md#KillExecutorsOnHost)时

### <span id="killExecutorsOnHost"> 杀死主机上的 Executor { #killing-executors-on-host }

```scala
killExecutorsOnHost(
  host: String): Boolean
```

以下情况会使用：

* 请求 `BlacklistTracker` [杀死被列入黑名单的节点上的 executor](../scheduler/BlacklistTracker.md#killExecutorsOnBlacklistedNode) 时

### <span id="requestExecutors"> 申请额外的 Executor { #requesting-additional-executors }

```scala
requestExecutors(
  numAdditionalExecutors: Int): Boolean
```

向集群管理器申请额外的 executor。如果集群管理器已确认该请求，则返回 `true`，否则返回 `false`。

以下情况会使用：

* 向 `SparkContext` 申请[额外的 executor](../SparkContext.md#requestExecutors) 时

### <span id="requestTotalExecutors"> 更新 Executor 总数 { #updating-total-executors }

```scala
requestTotalExecutors(
  resourceProfileIdToNumExecutors: Map[Int, Int],
  numLocalityAwareTasksPerResourceProfileId: Map[Int, Int],
  hostToLocalTaskCount: Map[Int, Map[String, Int]]): Boolean
```

将所需的 executor 确切数量告知集群管理器。如果集群管理器已确认该请求，则返回 `true`，否则返回 `false`。

以下情况会使用：

* 请求 `SparkContext` [更新 executor 总数](../SparkContext.md#requestTotalExecutors)时

* 调用 `ExecutorAllocationManager` 的 [start](ExecutorAllocationManager.md#start)、[updateAndSyncNumExecutorsTarget](ExecutorAllocationManager.md#updateAndSyncNumExecutorsTarget)、[addExecutors](ExecutorAllocationManager.md#addExecutors)、[removeExecutors](ExecutorAllocationManager.md#removeExecutors) 时

## 实现 { #implementations }

* [CoarseGrainedSchedulerBackend](../scheduler/CoarseGrainedSchedulerBackend.md)
* `KubernetesClusterSchedulerBackend`（[Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesClusterSchedulerBackend)）
* `MesosCoarseGrainedSchedulerBackend`
* `StandaloneSchedulerBackend`（[Spark Standalone]({{ book.spark_standalone }}/StandaloneSchedulerBackend)）
* `YarnSchedulerBackend`

## <span id="killExecutor"> 杀死单个 Executor { #killing-single-executor }

```scala
killExecutor(
  executorId: String): Boolean
```

`killExecutor` 会[杀死给定的 executor](#killExecutors)。

以下情况会使用 `killExecutor`：

* `ExecutorAllocationManager` [移除某个 executor](ExecutorAllocationManager.md#removeExecutor) 时
* [请求 `SparkContext` 杀死 executor](../SparkContext.md#killExecutors) 时

## <span id="decommissionExecutors"> 下线 Executor { #decommissioning-executors }

```scala
decommissionExecutors(
  executorsAndDecomInfo: Array[(String, ExecutorDecommissionInfo)],
  adjustTargetNumExecutors: Boolean,
  triggeredByExecutor: Boolean): Seq[String]
```

`decommissionExecutors` 会[杀死](#killExecutors)给定的 executor。

以下情况会使用 `decommissionExecutors`：

* 请求 `ExecutorAllocationClient` [下线单个 executor](#decommissionExecutor) 时
* 请求 `ExecutorAllocationManager` [移除 executor](ExecutorAllocationManager.md#removeExecutors) 时
* 调用 `StandaloneSchedulerBackend`（[Spark Standalone]({{ book.spark_standalone }}/StandaloneSchedulerBackend)）的 `executorDecommissioned` 时

## <span id="decommissionExecutor"> 下线单个 Executor { #decommissioning-single-executor }

```scala
decommissionExecutor(
  executorId: String,
  decommissionInfo: ExecutorDecommissionInfo,
  adjustTargetNumExecutors: Boolean,
  triggeredByExecutor: Boolean = false): Boolean
```

`decommissionExecutor`……FIXME

以下情况会使用 `decommissionExecutor`：

* 请求 `DriverEndpoint` [处理 ExecutorDecommissioning 消息](../scheduler/DriverEndpoint.md#ExecutorDecommissioning)时
