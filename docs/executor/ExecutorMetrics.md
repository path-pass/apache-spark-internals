---
tags:
  - DeveloperApi
---

# ExecutorMetrics { #executormetrics }

`ExecutorMetrics` 是 executor 指标的集合。

## 创建实例 { #creating-instance }

创建 `ExecutorMetrics` 需要以下参数：

* <span id="metrics"> 指标

以下情况会创建 `ExecutorMetrics`：

* 调用 `SparkContext` 的 [reportHeartBeat](../SparkContext.md#reportHeartBeat) 时
* 请求 `DAGScheduler` [发布 SparkListenerTaskEnd 事件](../scheduler/DAGScheduler.md#postTaskEnd)时
* 调用 `ExecutorMetricsPoller` 的 [getExecutorUpdates](ExecutorMetricsPoller.md#getExecutorUpdates) 时
* 调用 `ExecutorMetricsJsonDeserializer` 的 `deserialize` 时
* 调用 `JsonProtocol` 的 [executorMetricsFromJson](../history-server/JsonProtocol.md#executorMetricsFromJson) 时

## <span id="getCurrentMetrics"> 当前指标值 { #current-metric-values }

```scala
getCurrentMetrics(
  memoryManager: MemoryManager): Array[Long]
```

`getCurrentMetrics` 返回各个[指标获取器](ExecutorMetricType.md#metricGetters)获取的[指标值](ExecutorMetricType.md#getMetricValues)。

由于一个指标获取器（类型）可以报告多个指标，结果集合的长度等于[指标数](ExecutorMetricType.md#numMetrics)（至少等于指标获取器的个数）。指标值的排列顺序很重要，它与 [metricGetters](ExecutorMetricType.md#metricGetters) 中获取器的排列顺序完全一致。

以下情况会使用 `getCurrentMetrics`：

* 调用 `SparkContext` 的 [reportHeartBeat](../SparkContext.md#reportHeartBeat) 时
* 调用 `ExecutorMetricsPoller` 的 [poll](ExecutorMetricsPoller.md#poll) 时
