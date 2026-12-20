# Source { #source }

`Source` 是[指标源](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="metricRegistry"> MetricRegistry { #metricregistry }

```scala
metricRegistry: MetricRegistry
```

`MetricRegistry`（[Codahale Metrics]({{ codahale.api }}/com/codahale/metrics/MetricRegistry.html)）

以下情况会使用：

* 请求 `MetricsSystem` [注册指标源](MetricsSystem.md#registerSource)时

### <span id="sourceName"> 源名称 { #source-name }

```scala
sourceName: String
```

以下情况会使用：

* 请求 `MetricsSystem` [构建指标源标识符](MetricsSystem.md#buildRegistryName)，以及调用它的 [getSourcesByName](MetricsSystem.md#getSourcesByName) 时

## 实现 { #implementations }

* [AccumulatorSource](../accumulators/AccumulatorSource.md)
* [AppStatusSource](../status/AppStatusSource.md)
* [BlockManagerSource](../storage/BlockManagerSource.md)
* [DAGSchedulerSource](../scheduler/DAGSchedulerSource.md)
* [ExecutorAllocationManagerSource](../dynamic-allocation/ExecutorAllocationManagerSource.md)
* [ExecutorMetricsSource](../executor/ExecutorMetricsSource.md)
* [ExecutorSource](../executor/ExecutorSource.md)
* [JvmSource](JvmSource.md)
* [ShuffleMetricsSource](../storage/ShuffleMetricsSource.md)
* *其他*
