# ShuffleExternalSorter { #shuffleexternalsorter }

`ShuffleExternalSorter` 是一种能高效利用缓存的专用排序器，用于对由压缩后的记录指针和分区 ID 组成的数组进行排序。

在 `ShuffleExternalSorter` 的排序数组中，每条记录仅占 8 个字节，因此缓存可以容纳更多的数组元素。

`ShuffleExternalSorter` 只由 [UnsafeShuffleWriter](UnsafeShuffleWriter.md#ShuffleExternalSorter) [创建](#creating-instance)和使用。

![ShuffleExternalSorter 与 UnsafeShuffleWriter](../images/shuffle/ShuffleExternalSorter.png)

## <span id="MemoryConsumer"> MemoryConsumer { #memoryconsumer }

`ShuffleExternalSorter` 是一种 [MemoryConsumer](../memory/MemoryConsumer.md)，页大小为 128 MB（除非 [TaskMemoryManager](../memory/TaskMemoryManager.md#pageSizeBytes) 使用更小的值）。

`ShuffleExternalSorter` 可以[溢写到磁盘以释放执行内存](#spill)。

## 配置属性 { #configuration-properties }

### <span id="fileBufferSizeBytes"> spark.shuffle.file.buffer { #sparkshufflefilebuffer }

`ShuffleExternalSorter` 使用配置属性 [spark.shuffle.file.buffer](../configuration-properties.md#spark.shuffle.file.buffer) 来……FIXME

### <span id="numElementsForSpillThreshold"> spark.shuffle.spill.numElementsForceSpillThreshold { #sparkshufflespillnumelementsforcespillthreshold }

`ShuffleExternalSorter` 使用配置属性 [spark.shuffle.spill.numElementsForceSpillThreshold](../configuration-properties.md#spark.shuffle.spill.numElementsForceSpillThreshold) 来……FIXME

## 创建实例 { #creating-instance }

创建 `ShuffleExternalSorter` 需要以下参数：

* <span id="memoryManager"> [TaskMemoryManager](../memory/TaskMemoryManager.md)
* <span id="blockManager"> [BlockManager](../storage/BlockManager.md)
* <span id="taskContext"> [TaskContext](../scheduler/TaskContext.md)
* <span id="initialSize"> 初始大小
* <span id="numPartitions"> 分区数
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="writeMetrics"> [ShuffleWriteMetricsReporter](ShuffleWriteMetricsReporter.md)

以下情况会创建 `ShuffleExternalSorter`：

* 请求 `UnsafeShuffleWriter` [打开 ShuffleExternalSorter](UnsafeShuffleWriter.md#open) 时

## <span id="inMemSorter"> ShuffleInMemorySorter { #shuffleinmemorysorter }

`ShuffleExternalSorter` 管理一个 [ShuffleInMemorySorter](ShuffleInMemorySorter.md)：

* `ShuffleInMemorySorter` 在 `ShuffleExternalSorter` 创建时随即创建

* 调用 `ShuffleExternalSorter` 的 [cleanupResources](#cleanupResources) 和 [closeAndGetSpills](#closeAndGetSpills) 时，会请求 `ShuffleInMemorySorter` [释放内存](ShuffleInMemorySorter.md#free)，并解除对它的引用（设为 ``null``）

`ShuffleExternalSorter` 在以下操作中使用 `ShuffleInMemorySorter`：

* [writeSortedFile](#writeSortedFile)
* [spill](#spill)
* [getMemoryUsage](#getMemoryUsage)
* [growPointerArrayIfNecessary](#growPointerArrayIfNecessary)
* [insertRecord](#insertRecord)

## <span id="spill"> 溢写到磁盘 { #spilling-to-disk }

```java
long spill(
  long size,
  MemoryConsumer trigger)
```

`spill` 是 [MemoryConsumer](../memory/MemoryConsumer.md#spill) 抽象的一部分。

---

`spill` 返回溢写的内存字节数（_溢写大小_）。

`spill` 会记录如下 INFO 日志：

```text
Thread [threadId] spilling sort data of [memoryUsage] to disk ([spillsSize] [time|times] so far)
```

`spill` 调用 [writeSortedFile](#writeSortedFile)，并将 `isLastFile` 标志设为 `false`。

`spill` [释放执行内存](#freeMemory)，并把溢写的内存字节数记为 `spillSize`。

`spill` 调用 [ShuffleInMemorySorter](#inMemSorter) 的 [reset](ShuffleInMemorySorter.md#reset)。

最后，`spill` 从 [TaskContext](#taskContext) 获取 [TaskMetrics](../scheduler/TaskContext.md#taskMetrics)，并通过它[累加已溢写的内存字节数](../executor/TaskMetrics.md#incMemoryBytesSpilled)。

## <span id="closeAndGetSpills"> closeAndGetSpills { #closeandgetspills }

```java
SpillInfo[] closeAndGetSpills()
```

`closeAndGetSpills`……FIXME

调用 `UnsafeShuffleWriter` 的 [closeAndWriteOutput](UnsafeShuffleWriter.md#closeAndWriteOutput) 时会使用 `closeAndGetSpills`。

## <span id="getMemoryUsage"> getMemoryUsage { #getmemoryusage }

```java
long getMemoryUsage()
```

`getMemoryUsage`……FIXME

创建 `ShuffleExternalSorter` 时，以及调用它的 [spill](#spill) 和 [updatePeakMemoryUsed](#updatePeakMemoryUsed) 时，会使用 `getMemoryUsage`。

## <span id="updatePeakMemoryUsed"> updatePeakMemoryUsed { #updatepeakmemoryused }

```java
void updatePeakMemoryUsed()
```

`updatePeakMemoryUsed`……FIXME

调用 `ShuffleExternalSorter` 的 [getPeakMemoryUsedBytes](#getPeakMemoryUsedBytes) 和 [freeMemory](#freeMemory) 时会使用 `updatePeakMemoryUsed`。

## <span id="writeSortedFile"> writeSortedFile { #writesortedfile }

```java
void writeSortedFile(
  boolean isLastFile)
```

`writeSortedFile`……FIXME

---

以下情况会使用 `writeSortedFile`：

* 调用 `ShuffleExternalSorter` 的 [spill](#spill) 和 [closeAndGetSpills](#closeAndGetSpills) 时

## <span id="cleanupResources"> cleanupResources { #cleanupresources }

```java
void cleanupResources()
```

`cleanupResources`……FIXME

请求 `UnsafeShuffleWriter` [写入记录](UnsafeShuffleWriter.md#write)或调用其 [stop](UnsafeShuffleWriter.md#stop) 时会使用 `cleanupResources`。

## <span id="insertRecord"> 把序列化记录插入 ShuffleInMemorySorter { #inserting-serialized-record-into-shuffleinmemorysorter }

```java
void insertRecord(
  Object recordBase,
  long recordOffset,
  int length,
  int partitionId)
```

`insertRecord`……FIXME

`insertRecord` 执行 [growPointerArrayIfNecessary](#growPointerArrayIfNecessary)。

`insertRecord`……FIXME

`insertRecord` 执行 [acquireNewPageIfNecessary](#acquireNewPageIfNecessary)。

`insertRecord`……FIXME

调用 `UnsafeShuffleWriter` 的 [insertRecordIntoSorter](UnsafeShuffleWriter.md#insertRecordIntoSorter) 时会使用 `insertRecord`

### <span id="growPointerArrayIfNecessary"> growPointerArrayIfNecessary { #growpointerarrayifnecessary }

```java
void growPointerArrayIfNecessary()
```

`growPointerArrayIfNecessary`……FIXME

### <span id="acquireNewPageIfNecessary"> acquireNewPageIfNecessary { #acquirenewpageifnecessary }

```java
void acquireNewPageIfNecessary(
  int required)
```

`acquireNewPageIfNecessary`……FIXME

## <span id="freeMemory"> freeMemory { #freememory }

```java
long freeMemory()
```

`freeMemory`……FIXME

调用 `ShuffleExternalSorter` 的 [spill](#spill)、[cleanupResources](#cleanupResources) 和 [closeAndGetSpills](#closeAndGetSpills) 时会使用 `freeMemory`。

## <span id="getPeakMemoryUsedBytes"> 内存使用峰值 { #peak-memory-used }

```java
long getPeakMemoryUsedBytes()
```

`getPeakMemoryUsedBytes`……FIXME

调用 `UnsafeShuffleWriter` 的 [updatePeakMemoryUsed](UnsafeShuffleWriter.md#updatePeakMemoryUsed) 时会使用 `getPeakMemoryUsedBytes`。

## 日志 { #logging }

为 `org.apache.spark.shuffle.sort.ShuffleExternalSorter` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.shuffle.sort.ShuffleExternalSorter=ALL
```

参见[日志](../spark-logging.md)。
