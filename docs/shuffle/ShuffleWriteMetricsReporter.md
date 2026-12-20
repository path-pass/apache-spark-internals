# ShuffleWriteMetricsReporter { #shufflewritemetricsreporter }

`ShuffleWriteMetricsReporter` 是对 [shuffle 写入指标报告器](#implementations)的[抽象](#contract)。

## 契约 { #contract }

### <span id="decBytesWritten"> decBytesWritten { #decbyteswritten }

```scala
decBytesWritten(
  v: Long): Unit
```

### <span id="decRecordsWritten"> decRecordsWritten { #decrecordswritten }

```scala
decRecordsWritten(
  v: Long): Unit
```

### <span id="incBytesWritten"> incBytesWritten { #incbyteswritten }

```scala
incBytesWritten(
  v: Long): Unit
```

### <span id="incRecordsWritten"> incRecordsWritten { #increcordswritten }

```scala
incRecordsWritten(
  v: Long): Unit
```

参见 [ShuffleWriteMetrics](../executor/ShuffleWriteMetrics.md#incRecordsWritten)

以下情况会使用：

* 调用 `ShufflePartitionPairsWriter` 的 `recordWritten` 时
* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](ShuffleExternalSorter.md#writeSortedFile) 时
* 请求 `DiskBlockObjectWriter` [记录写入的字节数](../storage/DiskBlockObjectWriter.md#recordWritten)时

### <span id="incWriteTime"> incWriteTime { #incwritetime }

```scala
incWriteTime(
  v: Long): Unit
```

以下情况会使用：

* 请求 `BypassMergeSortShuffleWriter` [写入分区记录](BypassMergeSortShuffleWriter.md#write)或调用其 [writePartitionedData](BypassMergeSortShuffleWriter.md#writePartitionedData) 时
* 调用 `UnsafeShuffleWriter` 的 [mergeSpillsWithTransferTo](UnsafeShuffleWriter.md#mergeSpillsWithTransferTo) 时
* 调用 `DiskBlockObjectWriter` 的 [commitAndGet](../storage/DiskBlockObjectWriter.md#commitAndGet) 时
* 调用 `TimeTrackingOutputStream` 的 `write`、`flush` 和 `close` 时

## 实现 { #implementations }

* [ShuffleWriteMetrics](../executor/ShuffleWriteMetrics.md)
* SQLShuffleWriteMetricsReporter ([Spark SQL]({{ book.spark_sql }}/physical-operators/SQLShuffleWriteMetricsReporter))
