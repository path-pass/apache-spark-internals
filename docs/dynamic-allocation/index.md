# Executor 动态分配 { #dynamic-allocation-of-executors }

**Executor 动态分配**（Dynamic Allocation of Executors，也叫 _动态资源分配_ 或 _弹性伸缩_，即 Dynamic Resource Allocation / Elastic Scaling）是 Spark 的一项服务，用于按需动态添加和移除 [Spark executor](../executor/Executor.md)，以匹配工作负载。

“传统”的静态分配会让 Spark 应用程序预先占用 CPU 和内存资源（不管最终实际会用多少）；动态分配则不同，需要多少就分配多少，不会多给。它根据工作负载增减 executor 的数量：空闲的 executor 会被移除，而当有待处理的任务在等待可供其运行的 executor 时，动态分配就会去申请 executor。

满足以下条件时，会启用动态分配（`SparkContext` 会创建 [ExecutorAllocationManager](../SparkContext-creating-instance-internals.md#ExecutorAllocationManager)）：

1. 启用了配置属性 [spark.dynamicAllocation.enabled](configuration-properties.md#spark.dynamicAllocation.enabled)

1. [spark.master](../configuration-properties.md#spark.master) 不是 `local`

1. [SchedulerBackend](../SparkContext.md#schedulerBackend) 是 [ExecutorAllocationClient](ExecutorAllocationClient.md)

[ExecutorAllocationManager](ExecutorAllocationManager.md) 是动态资源分配的核心。

启用动态分配时，建议使用[外部 Shuffle 服务](../external-shuffle-service/index.md)。

动态分配按以下策略增减 executor：

1. **扩容策略**：有待处理的任务时申请新的 executor，并按指数方式增加 executor 数量。这是因为 executor 启动较慢，而 Spark 应用程序可能还需要更多 executor。
2. **缩容策略**：移除已空闲 [spark.dynamicAllocation.executorIdleTimeout](configuration-properties.md#spark.dynamicAllocation.executorIdleTimeout) 秒的 executor。

## 性能指标 { #performance-metrics }

[ExecutorAllocationManagerSource](ExecutorAllocationManagerSource.md) 指标源用于上报性能指标。

## SparkContext.killExecutors { #sparkcontextkillexecutors }

启用动态分配时，不支持 [SparkContext.killExecutors](../SparkContext.md#killExecutors)。

## 可编程的动态分配 { #programmable-dynamic-allocation }

`SparkContext` 提供了一个[用于增减 executor 的开发者 API](../SparkContext.md#dynamic-allocation)。

## <span id="getDynamicAllocationInitialExecutors"> 获取动态分配的初始 executor 数 { #getting-initial-number-of-executors-for-dynamic-allocation }

```scala
getDynamicAllocationInitialExecutors(conf: SparkConf): Int
```

`getDynamicAllocationInitialExecutors` 首先确保 [spark.dynamicAllocation.initialExecutors](configuration-properties.md#spark.dynamicAllocation.initialExecutors) 大于或等于 [spark.dynamicAllocation.minExecutors](configuration-properties.md#spark.dynamicAllocation.minExecutors)。

!!! note

    如果没有设置 [spark.dynamicAllocation.initialExecutors](configuration-properties.md#spark.dynamicAllocation.initialExecutors)，它会回退为 [spark.dynamicAllocation.minExecutors](configuration-properties.md#spark.dynamicAllocation.minExecutors)。那为什么还要在日志里打印 WARN 消息？

如果不满足，日志中会出现如下 WARN 消息：

```text
spark.dynamicAllocation.initialExecutors less than spark.dynamicAllocation.minExecutors is invalid, ignoring its setting, please update your configs.
```

`getDynamicAllocationInitialExecutors` 会确保 [spark.executor.instances](../configuration-properties.md#spark.executor.instances) 大于 [spark.dynamicAllocation.minExecutors](configuration-properties.md#spark.dynamicAllocation.minExecutors)。

!!! note

    如果没有显式定义，[spark.executor.instances](../configuration-properties.md#spark.executor.instances) 和 [spark.dynamicAllocation.minExecutors](configuration-properties.md#spark.dynamicAllocation.minExecutors) 都会回退为 `0`。

如果不满足，日志中会出现如下 WARN 消息：

```text
spark.executor.instances less than spark.dynamicAllocation.minExecutors is invalid, ignoring its setting, please update your configs.
```

`getDynamicAllocationInitialExecutors` 把初始 executor 数设为以下各项中的最大值：

* [spark.dynamicAllocation.minExecutors](configuration-properties.md#spark.dynamicAllocation.minExecutors)
* [spark.dynamicAllocation.initialExecutors](configuration-properties.md#spark.dynamicAllocation.initialExecutors)
* [spark.executor.instances](../configuration-properties.md#spark.executor.instances)
* `0`

日志中会出现如下 INFO 消息：

```text
Using initial executors = [initialExecutors], max of spark.dynamicAllocation.initialExecutors, spark.dynamicAllocation.minExecutors and spark.executor.instances
```

请求 `ExecutorAllocationManager` [设置初始 executor 数](ExecutorAllocationManager.md#initialNumExecutors)时，会使用 `getDynamicAllocationInitialExecutors`。

## 参考资料 { #resources }

### 文档 { #documentation }

* Apache Spark 官方文档中的 [Dynamic Allocation](https://spark.apache.org/docs/latest/configuration.html#dynamic-allocation)
* Cloudera Data Platform（CDP）文档中的 [Dynamic allocation](https://docs.cloudera.com/runtime/latest/running-spark-applications/topics/spark-yarn-dynamic-allocation.html)

### 幻灯片 { #slides }

* Databricks 的 [Dynamic Allocation in Spark](http://www.slideshare.net/databricks/dynamic-allocation-in-spark)
