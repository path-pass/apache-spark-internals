# ExecutorSource { #executorsource }

`ExecutorSource` 是 [Executor](Executor.md#executorSource) 的 [Source](../metrics/Source.md)。

![JConsole 中的 ExecutorSource（使用 Spark Standalone）](../images/executor/spark-executorsource-jconsole.png)

## 创建实例 { #creating-instance }

创建 `ExecutorSource` 需要以下参数：

* <span id="threadPool"> [ThreadPoolExecutor](Executor.md#threadPool)
* <span id="executorId"> [Executor ID](Executor.md#executorId)（*未使用*）
* <span id="fileSystemSchemes"> 要上报的文件系统 scheme（由 [spark.executor.metrics.fileSystemSchemes](../configuration-properties.md#spark.executor.metrics.fileSystemSchemes) 指定）

以下情况会创建 `ExecutorSource`：

* [创建](Executor.md#executorSource) `Executor` 时

## <span id="sourceName"> 名称 { #name }

`ExecutorSource` 的名称是 **executor**。

## <span id="metricRegistry"> 指标 { #metrics }

```scala
metricRegistry: MetricRegistry
```

`metricRegistry` 是 [Source](../metrics/Source.md#metricRegistry) 抽象的一部分。

名称 | 说明
-----|----------
 threadpool.activeTasks | 正在执行任务的线程数的近似值（基于 [ThreadPoolExecutor.getActiveCount]({{ java.api }}/java/util/concurrent/ThreadPoolExecutor.html)）
 _其他_ |
