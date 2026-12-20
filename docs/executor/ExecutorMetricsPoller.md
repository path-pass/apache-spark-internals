# ExecutorMetricsPoller { #executormetricspoller }

## 创建实例 { #creating-instance }

创建 `ExecutorMetricsPoller` 需要以下参数：

* <span id="memoryManager"> [MemoryManager](../memory/MemoryManager.md)
* <span id="pollingInterval"> [spark.executor.metrics.pollingInterval](../configuration-properties.md#spark.executor.metrics.pollingInterval)
* <span id="executorMetricsSource"> [ExecutorMetricsSource](ExecutorMetricsSource.md)

以下情况会创建 `ExecutorMetricsPoller`：

* [创建](Executor.md#metricsPoller) `Executor` 时

## <span id="poller"> executor-metrics-poller { #executor-metrics-poller }

[创建](#creating-instance) `ExecutorMetricsPoller` 时，如果 [spark.executor.metrics.pollingInterval](#pollingInterval) 大于 `0`，就会创建一个 `ScheduledExecutorService`（[Java]({{ java.api }}/java/util/concurrent/ScheduledExecutorService.html)）。

该 `ScheduledExecutorService` 管理 1 个守护线程，线程名前缀为 `executor-metrics-poller`。

从调用 `ExecutorMetricsPoller` 的 [start](#start) 开始，到调用 [stop](#stop) 为止，`ScheduledExecutorService` 每隔 [pollingInterval](#pollingInterval) 执行一次 [poll](#poll)。

## <span id="poll"> poll { #poll }

```scala
poll(): Unit
```

`poll`……FIXME

以下情况会使用 `poll`：

* 调用 `Executor` 的 [reportHeartBeat](Executor.md#reportHeartBeat) 时
* 调用 `ExecutorMetricsPoller` 的 [start](#start) 时
