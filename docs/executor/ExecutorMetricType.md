# ExecutorMetricType { #executormetrictype }

`ExecutorMetricType` 是 [executor 指标类型](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="getMetricValues"> 指标值 { #metric-values }

```scala
getMetricValues(
  memoryManager: MemoryManager): Array[Long]
```

以下情况会使用：

* 使用 `ExecutorMetrics` 工具获取[当前指标值](ExecutorMetrics.md#getCurrentMetrics)时

### <span id="names"> 指标名称 { #metric-names }

```scala
names: Seq[String]
```

以下情况会使用：

* 使用 `ExecutorMetricType` 工具获取 [metricToOffset](#metricToOffset) 和[指标数](#numMetrics)时

## 实现 { #implementations }

??? note "密封特质"
    `ExecutorMetricType` 是一个 Scala **密封特质（sealed trait）**，这意味着它的所有实现都位于同一个编译单元（单个文件）中。

    详见 [Scala Language Specification]({{ scala.spec }}/05-classes-and-objects.html#sealed)。

* `GarbageCollectionMetrics`
* `ProcessTreeMetrics`
* `SingleValueExecutorMetricType`
* `JVMHeapMemory`
* `JVMOffHeapMemory`
* `MBeanExecutorMetricType`
* `DirectPoolMemory`
* `MappedPoolMemory`
* `MemoryManagerExecutorMetricType`
* `OffHeapExecutionMemory`
* `OffHeapStorageMemory`
* `OffHeapUnifiedMemory`
* `OnHeapExecutionMemory`
* `OnHeapStorageMemory`
* `OnHeapUnifiedMemory`

## <span id="metricGetters"> Executor 指标获取器（有序的 ExecutorMetricType） { #executor-metric-getters-ordered-executormetrictypes }

`ExecutorMetricType` 定义了一个有序的 [ExecutorMetricType](#implementations) 集合：

1. `JVMHeapMemory`
1. `JVMOffHeapMemory`
1. `OnHeapExecutionMemory`
1. `OffHeapExecutionMemory`
1. `OnHeapStorageMemory`
1. `OffHeapStorageMemory`
1. `OnHeapUnifiedMemory`
1. `OffHeapUnifiedMemory`
1. `DirectPoolMemory`
1. `MappedPoolMemory`
1. `ProcessTreeMetrics`
1. `GarbageCollectionMetrics`

这种排序方式使得指标值可以用数组传递（以节省空间），其中每个数组下标都对应某一指标类型下的一个具体指标。

以下情况会使用 `metricGetters`：

* 使用 `ExecutorMetrics` 工具获取[当前指标值](ExecutorMetrics.md#getCurrentMetrics)时
* 使用 `ExecutorMetricType` 工具获取 [metricToOffset](#metricToOffset) 和 [numMetrics](#numMetrics) 时
