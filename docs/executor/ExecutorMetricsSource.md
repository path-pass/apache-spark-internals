# ExecutorMetricsSource { #executormetricssource }

`ExecutorMetricsSource` 是一种[指标源](../metrics/Source.md)。

## 创建实例 { #creating-instance }

创建 `ExecutorMetricsSource` 不需要参数。

以下情况会创建 `ExecutorMetricsSource`：

* [创建](../SparkContext.md#ExecutorMetricsSource) `SparkContext`（且启用了 [spark.metrics.executorMetricsSource.enabled](../metrics/configuration-properties.md#spark.metrics.executorMetricsSource.enabled)）时
* [创建](../executor/Executor.md#executorMetricsSource) `Executor`（且启用了 [spark.metrics.executorMetricsSource.enabled](../metrics/configuration-properties.md#spark.metrics.executorMetricsSource.enabled)）时

## <span id="sourceName"> 源名称 { #source-name }

```scala
sourceName: String
```

`sourceName` 是 **ExecutorMetrics**。

`sourceName` 是 [Source](../metrics/Source.md#sourceName) 抽象的一部分。

## <span id="register"> 向 MetricsSystem 注册 { #registering-with-metricssystem }

```scala
register(
  metricsSystem: MetricsSystem): Unit
```

`register` 为每个 [executor 指标](ExecutorMetricType.md#metricGetters)创建一个 `ExecutorMetricGauge`。

`register` 请求 [MetricRegistry](#metricRegistry) 注册每个[指标类型](ExecutorMetricType.md#metricGetters)。

最后，`register` 请求 [MetricRegistry](#metricRegistry) [注册](../metrics/MetricsSystem.md#registerSource)这个 `ExecutorMetricsSource`。

以下情况会使用 `register`：

* [创建](../SparkContext.md#ExecutorMetricsSource) `SparkContext` 时
* （非本地模式下）[创建](../executor/Executor.md#executorMetricsSource) `Executor` 时

## <span id="metricsSnapshot"> 指标快照 { #metrics-snapshot }

`ExecutorMetricsSource` 定义了内部注册表 `metricsSnapshot`，用于保存[每个指标](ExecutorMetricType.md#metricGetters)的值。

这些值在 [updateMetricsSnapshot](#updateMetricsSnapshot) 中更新，通过 `ExecutorMetricGauge` 读取。

### <span id="updateMetricsSnapshot"> updateMetricsSnapshot { #updatemetricssnapshot }

```scala
updateMetricsSnapshot(
  metricsUpdates: Array[Long]): Unit
```

`updateMetricsSnapshot` 用给定的 `metricsUpdates` 更新注册表 [metricsSnapshot](#metricsSnapshot)。

以下情况会使用 `updateMetricsSnapshot`：

* 调用 `SparkContext` 的 [reportHeartBeat](../SparkContext.md#reportHeartBeat) 时
* 调用 `ExecutorMetricsPoller` 的 [poll](../executor/ExecutorMetricsPoller.md#poll) 时
