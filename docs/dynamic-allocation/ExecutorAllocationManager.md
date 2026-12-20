# ExecutorAllocationManager { #executorallocationmanager }

`ExecutorAllocationManager` 可以根据处理负载动态分配 [executor](../executor/Executor.md)。

`ExecutorAllocationManager` 借助内部的 [ExecutorAllocationListener](ExecutorAllocationListener.md) 拦截 Spark 事件，由后者跟踪工作负载。

## 创建实例 { #creating-instance }

创建 `ExecutorAllocationManager` 需要以下参数：

* [ExecutorAllocationClient](#client)
* <span id="listenerBus"> [LiveListenerBus](../scheduler/LiveListenerBus.md)
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="cleaner"> [ContextCleaner](../core/ContextCleaner.md)（默认：`None`）
* <span id="clock"> `Clock`（默认：`SystemClock`）

[创建](../SparkContext-creating-instance-internals.md#ExecutorAllocationManager) [SparkContext](../SparkContext.md) 时（启用了 [Executor 动态分配](index.md)），会创建（并启动）`ExecutorAllocationManager`

### <span id="validateSettings"> 校验配置 { #validating-configuration }

```scala
validateSettings(): Unit
```

`validateSettings` 确保[动态分配的设置](index.md#settings)正确无误。

不满足以下条件时，`validateSettings` 会抛出 `SparkException`：

* [spark.dynamicAllocation.minExecutors](configuration-properties.md#spark.dynamicAllocation.minExecutors) 必须为正数

* [spark.dynamicAllocation.maxExecutors](configuration-properties.md#spark.dynamicAllocation.maxExecutors) 必须为 `0` 或更大

* [spark.dynamicAllocation.minExecutors](configuration-properties.md#spark.dynamicAllocation.minExecutors) 必须小于或等于 [spark.dynamicAllocation.maxExecutors](configuration-properties.md#spark.dynamicAllocation.maxExecutors)

* [spark.dynamicAllocation.executorIdleTimeout](configuration-properties.md#spark.dynamicAllocation.executorIdleTimeout) 必须大于 `0`

* 必须启用 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled)。

* 每个核的任务数，即 [spark.executor.cores](../executor/Executor.md#spark.executor.cores) 除以 [spark.task.cpus](../configuration-properties.md#spark.task.cpus)，不为零。

## 性能指标 { #performance-metrics }

`ExecutorAllocationManager` 使用 [ExecutorAllocationManagerSource](ExecutorAllocationManagerSource.md) 提供性能指标。

## <span id="executorMonitor"> ExecutorMonitor { #executormonitor }

`ExecutorAllocationManager` 在[创建](#creating-instance)时会创建一个 [ExecutorMonitor](ExecutorMonitor.md)。

`ExecutorAllocationManager` [启动](#start)时，会把 `ExecutorMonitor` [添加到](../scheduler/LiveListenerBus.md#addToManagementQueue) [LiveListenerBus](#listenerBus) 的管理队列。

`ExecutorAllocationManager` [启动](#start)时，会把 `ExecutorMonitor` [挂接](../core/ContextCleaner.md#attachListener)到 [ContextCleaner](#cleaner) 上。

调用 `ExecutorAllocationManager` 的 [reset](#reset) 时，会调用 `ExecutorMonitor` 的 [reset](ExecutorMonitor.md#reset)。

`ExecutorMonitor` 用于以下性能指标：

* [numberExecutorsPendingToRemove](ExecutorAllocationManagerSource.md#numberExecutorsPendingToRemove)（基于 [pendingRemovalCount](ExecutorMonitor.md#pendingRemovalCount)）
* [numberAllExecutors](ExecutorAllocationManagerSource.md#numberAllExecutors)（基于 [executorCount](ExecutorMonitor.md#executorCount)）

`ExecutorMonitor` 还用于以下场合：

* 调用 `ExecutorAllocationManager` 的 [schedule](#schedule) 时，使用 [timedOutExecutors](ExecutorMonitor.md#timedOutExecutors)
* 调用 `ExecutorAllocationManager` 的 [addExecutors](#addExecutors) 时，使用 [executorCount](ExecutorMonitor.md#executorCount)
* 调用 `ExecutorAllocationManager` 的 [removeExecutors](#removeExecutors) 时，使用 [executorCount](ExecutorMonitor.md#executorCount)、[pendingRemovalCount](ExecutorMonitor.md#pendingRemovalCount) 和 [executorsKilled](ExecutorMonitor.md#executorsKilled)

## <span id="listener"> ExecutorAllocationListener { #executorallocationlistener }

`ExecutorAllocationManager` 在[创建](#creating-instance)时会创建一个 [ExecutorAllocationListener](ExecutorAllocationListener.md)，用来拦截影响分配策略的 Spark 事件。

`ExecutorAllocationManager` [启动](#start)时，会把 `ExecutorAllocationListener` [添加到](../scheduler/LiveListenerBus.md#addToManagementQueue) [LiveListenerBus](#listenerBus) 的管理队列。

`ExecutorAllocationListener` 用于计算[所需 executor 的最大数量](#maxNumExecutorsNeeded)。

## <span id="executorAllocationRatio"><span id="spark.dynamicAllocation.executorAllocationRatio"> spark.dynamicAllocation.executorAllocationRatio { #sparkdynamicallocationexecutorallocationratio }

`ExecutorAllocationManager` 在 [maxNumExecutorsNeeded](#maxNumExecutorsNeeded) 中使用配置属性 [spark.dynamicAllocation.executorAllocationRatio](configuration-properties.md#spark.dynamicAllocation.executorAllocationRatio)。

## <span id="tasksPerExecutorForFullParallelism"> tasksPerExecutorForFullParallelism { #tasksperexecutorforfullparallelism }

`ExecutorAllocationManager` 根据配置属性 [spark.executor.cores](../configuration-properties.md#spark.executor.cores) 和 [spark.task.cpus](../configuration-properties.md#spark.task.cpus)，得出充分利用并行度时可向单个 executor 提交的任务数。

以下情况会使用：

* [maxNumExecutorsNeeded](#maxNumExecutorsNeeded)

## <span id="maxNumExecutorsNeeded"> 所需 Executor 的最大数量 { #maximum-number-of-executors-needed }

```scala
maxNumExecutorsNeeded(): Int
```

`maxNumExecutorsNeeded` 从 [ExecutorAllocationListener](#listener) 获取[待处理](ExecutorAllocationListener.md#totalPendingTasks)和[正在运行](ExecutorAllocationListener.md#totalRunningTasks)的任务数。

将待处理和正在运行的任务总数乘以 [executorAllocationRatio](#executorAllocationRatio)，再除以 [tasksPerExecutorForFullParallelism](#tasksPerExecutorForFullParallelism)，最后向上取整，即得到 `maxNumExecutorsNeeded` 的值。

`maxNumExecutorsNeeded` 用于：

* [updateAndSyncNumExecutorsTarget](#updateAndSyncNumExecutorsTarget)
* 性能指标 [numberMaxNeededExecutors](ExecutorAllocationManagerSource.md#numberMaxNeededExecutors)

## <span id="client"><span id="ExecutorAllocationClient"> ExecutorAllocationClient { #executorallocationclient }

`ExecutorAllocationManager` 在[创建](#creating-instance)时会得到一个 [ExecutorAllocationClient](ExecutorAllocationClient.md)。

## <span id="start"> 启动 ExecutorAllocationManager { #starting-executorallocationmanager }

```scala
start(): Unit
```

`start` 请求 [LiveListenerBus](#listenerBus) 把以下对象[添加到管理队列](../scheduler/LiveListenerBus.md#addToManagementQueue)：

* [ExecutorAllocationListener](#listener)
* [ExecutorMonitor](#executorMonitor)

`start` 请求 [ContextCleaner](#cleaner)（如果已定义）[挂接](../core/ContextCleaner.md#attachListener) [ExecutorMonitor](#executorMonitor)。

启动时会为 [schedule](#schedule) 创建一个 `scheduleTask`（一个 Java [Runnable]({{ java.api }}/java/lang/Runnable.html)）。

`start` 请求 [ScheduledExecutorService](#executor) 每 `100` ms 调度一次 `scheduleTask`。

!!! note
    `100` 这个调度间隔不可配置。

`start` 通过 [ExecutorAllocationClient](#client)，使用以下参数[申请所需的 executor 总数](ExecutorAllocationClient.md#requestTotalExecutors)：

* [numExecutorsTarget](#numExecutorsTarget)
* [localityAwareTasks](#localityAwareTasks)
* [hostToLocalTaskCount](#hostToLocalTaskCount)

[创建](../SparkContext-creating-instance-internals.md#ExecutorAllocationManager) `SparkContext` 时会使用 `start`。

### <span id="schedule"> 调度 Executor { #scheduling-executors }

```scala
schedule(): Unit
```

`schedule` 从 [ExecutorMonitor](#executorMonitor) 获取 [timedOutExecutors](ExecutorMonitor.md#timedOutExecutors)。

如果有要移除的 executor，`schedule` 会关闭内部标志 [initializing](#initializing)。

`schedule` 以当前时间执行 [updateAndSyncNumExecutorsTarget](#updateAndSyncNumExecutorsTarget)。

最后，如果有要移除的 executor，`schedule` 会[移除这些 executor](#removeExecutors)。

### <span id="updateAndSyncNumExecutorsTarget"> updateAndSyncNumExecutorsTarget { #updateandsyncnumexecutorstarget }

```scala
updateAndSyncNumExecutorsTarget(
  now: Long): Int
```

`updateAndSyncNumExecutorsTarget` 执行 [maxNumExecutorsNeeded](#maxNumExecutorsNeeded)。

`updateAndSyncNumExecutorsTarget`……FIXME

## <span id="stop"> 停止 ExecutorAllocationManager { #stopping-executorallocationmanager }

```scala
stop(): Unit
```

`stop` 关闭 <<spark-dynamic-executor-allocation, spark-dynamic-executor-allocation 分配线程池>>。

!!! note
    `stop` 会等待 10 秒，让终止过程完成。

调用 `SparkContext` 的 [stop](../SparkContext.md#stop) 时会使用 `stop`

## <span id="spark-dynamic-executor-allocation"><span id="executor"> spark-dynamic-executor-allocation 分配线程池 { #spark-dynamic-executor-allocation-allocation-executor }

`spark-dynamic-executor-allocation` 分配线程池是一个……FIXME

## <span id="executorAllocationManagerSource"> ExecutorAllocationManagerSource { #executorallocationmanagersource }

[ExecutorAllocationManagerSource](ExecutorAllocationManagerSource.md)

## <span id="removeExecutors"> 移除 Executor { #removing-executors }

```scala
removeExecutors(
  executors: Seq[(String, Int)]): Seq[String]
```

`removeExecutors`……FIXME

以下情况会使用 `removeExecutors`：

* 请求 `ExecutorAllocationManager` [调度 executor](#schedule) 时

## 日志 { #logging }

为 `org.apache.spark.ExecutorAllocationManager` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.ExecutorAllocationManager=ALL
```

参见[日志](../spark-logging.md)。
