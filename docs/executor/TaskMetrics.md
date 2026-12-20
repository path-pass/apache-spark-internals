---
tags:
  - DeveloperApi
---

# TaskMetrics { #taskmetrics }

`TaskMetrics` 是[任务](#Task)执行期间跟踪的[指标](#metrics)（[累加器](../accumulators/index.md)）的集合。

## 创建实例 { #creating-instance }

创建 `TaskMetrics` 不需要输入参数。

以下情况会创建 `TaskMetrics`：

* 调用 `Stage` 的 [makeNewStageAttempt](../scheduler/Stage.md#makeNewStageAttempt) 时

## 指标 { #metrics }

### <span id="shuffleWriteMetrics"> ShuffleWriteMetrics { #shufflewritemetrics }

[ShuffleWriteMetrics](ShuffleWriteMetrics.md)

* shuffle.write.bytesWritten
* shuffle.write.recordsWritten
* shuffle.write.writeTime

当 `TaskRunner` 即将结束[运行](TaskRunner.md#run)时，[ExecutorSource](ExecutorSource.md) 会通过 Dropwizard 指标系统对外提供 `ShuffleWriteMetrics` 的以下指标：

* shuffleBytesWritten
* shuffleRecordsWritten
* shuffleWriteTime

可以通过以下方式监控 `ShuffleWriteMetrics`：

* [StatsReportListener](../StatsReportListener.md)（[阶段完成](../StatsReportListener.md#onStageCompleted)时）
    * shuffle bytes written
* [JsonProtocol](../history-server/JsonProtocol.md)（调用 [taskMetricsToJson](../history-server/JsonProtocol.md#taskMetricsToJson) 时）
    * Shuffle Bytes Written
    * Shuffle Write Time
    * Shuffle Records Written

以下情况会使用 `shuffleWriteMetrics`：

* 从 `ShuffleWriteProcessor` 获取 [ShuffleWriteMetricsReporter](../shuffle/ShuffleWriteProcessor.md#createMetricsReporter) 时
* [创建](../shuffle/SortShuffleWriter.md#writeMetrics) `SortShuffleWriter` 时
* 请求 `AppStatusListener` [处理 SparkListenerTaskEnd](../status/AppStatusListener.md#onTaskEnd) 时
* 调用 `LiveTask` 的 `updateMetrics` 时
* 调用 `ExternalSorter` 的 [writePartitionedFile](../shuffle/ExternalSorter.md#writePartitionedFile)（用于创建 [DiskBlockObjectWriter](../storage/DiskBlockObjectWriter.md#writeMetrics)）或 [writePartitionedMapOutput](../shuffle/ExternalSorter.md#writePartitionedMapOutput) 时
* 从 `ShuffleExchangeExec`（[Spark SQL]({{ book.spark_sql }}/physical-operators/ShuffleExchangeExec)）获取 `ShuffleWriteProcessor`（用于创建 [ShuffleDependency](../rdd/ShuffleDependency.md#shuffleWriterProcessor)）时

### <span id="_memoryBytesSpilled"><span id="memoryBytesSpilled"><span id="incMemoryBytesSpilled"><span id="MEMORY_BYTES_SPILLED"> 内存溢写字节数 { #memory-bytes-spilled }

某个阶段中各任务溢写的内存字节数

`_memoryBytesSpilled` 是一个名为 `internal.metrics.memoryBytesSpilled` 的 `LongAccumulator`。

`memoryBytesSpilled` 指标通过 [ExecutorSource](ExecutorSource.md)（使用 Dropwizard 指标系统）以 [memoryBytesSpilled](ExecutorSource.md#METRIC_MEMORY_BYTES_SPILLED) 的名称对外暴露。

#### memoryBytesSpilled { #memorybytesspilled }

```scala
memoryBytesSpilled: Long
```

`memoryBytesSpilled` 是所有任务溢写的内存字节数之和。

---

以下情况会使用 `memoryBytesSpilled`：

* 调用 `SpillListener` 的 [onStageCompleted](../SpillListener.md#onStageCompleted) 时
* 调用 `TaskRunner` 的 [run](TaskRunner.md#run)（并更新 Dropwizard 指标系统中的任务指标）时
* 调用 `LiveTask` 的 `updateMetrics` 时
* 调用 `JsonProtocol` 的 [taskMetricsToJson](../history-server/JsonProtocol.md#taskMetricsToJson) 时

#### incMemoryBytesSpilled { #incmemorybytesspilled }

```scala
incMemoryBytesSpilled(
  v: Long): Unit
```

`incMemoryBytesSpilled` 把 `v` 的值加到指标 [_memoryBytesSpilled](#_memoryBytesSpilled) 上。

---

以下情况会使用 `incMemoryBytesSpilled`：

* 调用 `Aggregator` 的 [updateMetrics](../rdd/Aggregator.md#updateMetrics) 时
* 调用 `BasePythonRunner.ReaderIterator` 的 `handleTimingData` 时
* 请求 `CoGroupedRDD` [计算分区](../rdd/CoGroupedRDD.md#compute)时
* 调用 `ShuffleExternalSorter` 的 [spill](../shuffle/ShuffleExternalSorter.md#spill) 时
* 调用 `JsonProtocol` 的 [taskMetricsFromJson](../history-server/JsonProtocol.md#taskMetricsFromJson) 时
* 调用 `ExternalSorter` 的 [insertAllAndUpdateMetrics](../shuffle/ExternalSorter.md#insertAllAndUpdateMetrics)、[writePartitionedFile](../shuffle/ExternalSorter.md#writePartitionedFile)、[writePartitionedMapOutput](../shuffle/ExternalSorter.md#writePartitionedMapOutput) 时
* 调用 `UnsafeExternalSorter` 的 [createWithExistingInMemorySorter](../memory/UnsafeExternalSorter.md#createWithExistingInMemorySorter)、[spill](../memory/UnsafeExternalSorter.md#spill) 时
* 调用 `UnsafeExternalSorter.SpillableIterator` 的 `spill` 时

## <span id="TaskContext"> TaskContext { #taskcontext }

`TaskMetrics` 可以通过 [TaskContext.taskMetrics](../scheduler/TaskContext.md#taskMetrics) 访问。

```scala
TaskContext.get.taskMetrics
```

## <span id="Serializable"> Serializable { #serializable }

`TaskMetrics` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable.html)）。

## <span id="Task"> Task { #task }

`TaskMetrics` 是 [Task](../scheduler/Task.md#metrics) 的一部分。

```scala
task.metrics
```

## <span id="SparkListener"> SparkListener { #sparklistener }

可以通过 [SparkListener](../SparkListener.md) 拦截 [SparkListenerTaskEnd](../SparkListenerTaskEnd.md) 事件来获取 `TaskMetrics`。

## <span id="StatsReportListener"> StatsReportListener { #statsreportlistener }

[StatsReportListener](../StatsReportListener.md) 可以在运行时（阶段完成后）提供汇总统计信息。

## Spark 历史服务器 { #spark-history-server }

Spark 历史服务器使用 [EventLoggingListener](../history-server/EventLoggingListener.md) 拦截执行后的统计信息（包括 `TaskMetrics`）。
