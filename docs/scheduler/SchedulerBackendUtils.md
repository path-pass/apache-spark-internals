# SchedulerBackendUtils 工具 { #schedulerbackendutils-utility }

## <span id="DEFAULT_NUMBER_EXECUTORS"> 默认 executor 数 { #default-number-of-executors }

`SchedulerBackendUtils` 的默认 executor 数为 `2`。

## <span id="getInitialTargetExecutorNumber"> getInitialTargetExecutorNumber { #getinitialtargetexecutornumber }

```scala
getInitialTargetExecutorNumber(
  conf: SparkConf,
  numExecutors: Int = DEFAULT_NUMBER_EXECUTORS): Int
```

`getInitialTargetExecutorNumber` 根据[是否启用了 Executor 动态分配](../Utils.md#isDynamicAllocationEnabled)分别处理。

未启用 [Executor 动态分配](../dynamic-allocation/index.md)时，如果定义了配置属性 [spark.executor.instances](../configuration-properties.md#spark.executor.instances)，`getInitialTargetExecutorNumber` 就使用它，否则使用给定的 `numExecutors`，其默认值为 [DEFAULT_NUMBER_EXECUTORS](#DEFAULT_NUMBER_EXECUTORS)。

启用 [Executor 动态分配](../dynamic-allocation/index.md)时，`getInitialTargetExecutorNumber` 执行 [getDynamicAllocationInitialExecutors](../Utils.md#getDynamicAllocationInitialExecutors)，并确保返回值介于以下两个配置属性的值之间：

* [spark.dynamicAllocation.minExecutors](../dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.minExecutors)
* [spark.dynamicAllocation.maxExecutors](../dynamic-allocation/configuration-properties.md#spark.dynamicAllocation.maxExecutors)

以下情况会使用 `getInitialTargetExecutorNumber`：

* 创建 `KubernetesClusterSchedulerBackend`（[Spark on Kubernetes]({{ book.spark_k8s }}/KubernetesClusterSchedulerBackend#initialExecutors)）时
* 使用 Spark on YARN 的 `YarnAllocator`、`YarnClientSchedulerBackend` 和 `YarnClusterSchedulerBackend` 时
