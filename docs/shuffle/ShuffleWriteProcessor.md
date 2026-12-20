# ShuffleWriteProcessor { #shufflewriteprocessor }

`ShuffleWriteProcessor` 控制 [ShuffleMapTask](../scheduler/ShuffleMapTask.md) 如何[把分区记录写入 shuffle 系统](#write)。

`ShuffleWriteProcessor` 用于创建 [ShuffleDependency](../rdd/ShuffleDependency.md#shuffleWriterProcessor)。

## 创建实例 { #creating-instance }

创建 `ShuffleWriteProcessor` 不需要参数。

以下情况会创建 `ShuffleWriteProcessor`：

* [创建](../rdd/ShuffleDependency.md#shuffleWriterProcessor) `ShuffleDependency` 时
* 调用物理算子 `ShuffleExchangeExec`（[Spark SQL]({{ book.spark_sql }}/physical-operators/ShuffleExchangeExec/)）的 `createShuffleWriteProcessor` 时

## <span id="write"> 把分区记录写入 Shuffle 系统 { #writing-partition-records-to-shuffle-system }

```scala
write(
  rdd: RDD[_],
  dep: ShuffleDependency[_, _, _],
  mapId: Long,
  context: TaskContext,
  partition: Partition): MapStatus
```

`write` 从 [ShuffleManager](ShuffleManager.md) 获取与给定 [ShuffleDependency](../rdd/ShuffleDependency.md) 的 [ShuffleHandle](#shuffleHandle) 对应的 [ShuffleWriter](ShuffleManager.md#getWriter)。

`write` 请求 `ShuffleWriter` [写出](ShuffleWriter.md#write)给定 [RDD](../rdd/RDD.md) 中指定 [Partition](../rdd/Partition.md) 的记录。

最后，`write` 调用 `ShuffleWriter` 的 [stop](ShuffleWriter.md#stop)，并将 `success` 标志设为 `true`。

如果出现任何 `Exception`，`write` 会调用 `ShuffleWriter` 的 [stop](ShuffleWriter.md#stop)，并将 `success` 标志设为 `false`。

调用 `ShuffleMapTask` 的 [run](../scheduler/ShuffleMapTask.md#runTask) 时会使用 `write`。

### <span id="createMetricsReporter"> 创建 MetricsReporter { #creating-metricsreporter }

```scala
createMetricsReporter(
  context: TaskContext): ShuffleWriteMetricsReporter
```

`createMetricsReporter` 根据给定的 [TaskContext](../scheduler/TaskContext.md) 创建一个 [ShuffleWriteMetricsReporter](ShuffleWriteMetricsReporter.md)。

`createMetricsReporter` 先从给定的 [TaskContext](../scheduler/TaskContext.md) 获取 [TaskMetrics](../executor/TaskMetrics.md#taskMetrics)，再从中获取 [ShuffleWriteMetrics](../executor/TaskMetrics.md#shuffleWriteMetrics)。
