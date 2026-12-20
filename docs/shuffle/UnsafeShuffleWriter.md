# UnsafeShuffleWriter { #unsafeshufflewriter }

`UnsafeShuffleWriter<K, V>` 是用于 [SerializedShuffleHandle](SerializedShuffleHandle.md) 的 [ShuffleWriter](ShuffleWriter.md)。

![UnsafeShuffleWriter、SortShuffleManager 与 SerializedShuffleHandle](../images/shuffle/UnsafeShuffleWriter.png)

`UnsafeShuffleWriter` 在[创建](#creating-instance)时[打开资源](#open)，即一个 [ShuffleExternalSorter](#sorter) 和若干缓冲区。

![UnsafeShuffleWriter 与 ShuffleExternalSorter](../images/shuffle/UnsafeShuffleWriter-ShuffleExternalSorter.png)

## 创建实例 { #creating-instance }

创建 `UnsafeShuffleWriter` 需要以下参数：

* <span id="blockManager"> [BlockManager](../storage/BlockManager.md)
* <span id="memoryManager"> [TaskMemoryManager](../memory/TaskMemoryManager.md)
* <span id="handle"> [SerializedShuffleHandle](SerializedShuffleHandle.md)
* <span id="mapId"> Map ID
* <span id="taskContext"> [TaskContext](../scheduler/TaskContext.md)
* <span id="sparkConf"> [SparkConf](../SparkConf.md)
* <span id="writeMetrics"> [ShuffleWriteMetricsReporter](ShuffleWriteMetricsReporter.md)
* <span id="shuffleExecutorComponents"> `ShuffleExecutorComponents`

从 `SortShuffleManager` 获取与 [SerializedShuffleHandle](SerializedShuffleHandle.md) 对应的 [ShuffleWriter](SortShuffleManager.md#getWriter) 时，会创建 `UnsafeShuffleWriter`。

`UnsafeShuffleWriter` 确保 reduce 分区数不超过 16MB（`1 << 24`），这是[可编码的分区标识符](SortShuffleManager.md#MAX_SHUFFLE_OUTPUT_PARTITIONS_FOR_SERIALIZED_MODE)的上限；否则抛出 `IllegalArgumentException`：

```text
UnsafeShuffleWriter can only be used for shuffles with at most 16777215 reduce partitions
```

`UnsafeShuffleWriter` 使用的[分区数](../rdd/Partitioner.md#numPartitions)来自 [Partitioner](../rdd/ShuffleDependency.md#partitioner)，该分区器由 [SerializedShuffleHandle](#handle) 对应的 [ShuffleDependency](BaseShuffleHandle.md#dependency) 使用。

!!! note
    shuffle 输出分区数最早在 `SortShuffleManager` [检查能否使用 SerializedShuffleHandle 作为 ShuffleHandle](SortShuffleManager.md#canUseSerializedShuffle) 时就受到限制，这一检查最终会选用 `UnsafeShuffleWriter`。

最后，`UnsafeShuffleWriter` [创建一个 ShuffleExternalSorter 和一个 SerializationStream](#open)。

## <span id="sorter"> ShuffleExternalSorter { #shuffleexternalsorter }

`UnsafeShuffleWriter` 使用一个 [ShuffleExternalSorter](ShuffleExternalSorter.md)。

`ShuffleExternalSorter` 在调用 `UnsafeShuffleWriter` 的 [open](#open) 时创建（即在[创建](#creating-instance) `UnsafeShuffleWriter` 期间）；在请求 `UnsafeShuffleWriter` [关闭内部资源并合并溢写文件](#closeAndWriteOutput)时解除引用（设为 ``null``）。

`UnsafeShuffleWriter` 执行以下操作时会使用它：

* [更新内存使用峰值](#updatePeakMemoryUsed)
* [写入记录](#write)
* [关闭内部资源并合并溢写文件](#closeAndWriteOutput)
* [插入记录](#insertRecordIntoSorter)
* [停止](#stop)

## <span id="shuffleBlockResolver"> IndexShuffleBlockResolver { #indexshuffleblockresolver }

[创建](#creating-instance) `UnsafeShuffleWriter` 时会传入一个 [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)。

`UnsafeShuffleWriter` 使用 IndexShuffleBlockResolver 来……FIXME

## <span id="DEFAULT_INITIAL_SER_BUFFER_SIZE"> 序列化缓冲区初始大小 { #initial-serialized-buffer-size }

`UnsafeShuffleWriter` 为[把序列化数据写入字节数组的输出流](#serBuffer)使用固定的缓冲区大小（默认：`1024 * 1024`）。

## <span id="inputBufferSizeInBytes"> inputBufferSizeInBytes { #inputbuffersizeinbytes }

`UnsafeShuffleWriter` 使用配置属性 [spark.shuffle.file.buffer](../configuration-properties.md#spark.shuffle.file.buffer) 来……FIXME

## <span id="outputBufferSizeInBytes"> outputBufferSizeInBytes { #outputbuffersizeinbytes }

`UnsafeShuffleWriter` 使用配置属性 [spark.shuffle.unsafe.file.output.buffer](../configuration-properties.md#spark.shuffle.unsafe.file.output.buffer) 来……FIXME

## <span id="transferToEnabled"> transferToEnabled { #transfertoenabled }

启用配置属性 [spark.file.transferTo](../configuration-properties.md#spark.file.transferTo) 时，`UnsafeShuffleWriter` 可以使用一种[基于 NIO 的专用快速合并过程](#mergeSpillsWithTransferTo)，避免额外的序列化/反序列化。

## <span id="initialSortBufferSize"><span id="DEFAULT_INITIAL_SORT_BUFFER_SIZE"> initialSortBufferSize { #initialsortbuffersize }

`UnsafeShuffleWriter` 在创建 [ShuffleExternalSorter](#sorter) 时（即调用 [open](#open) 时）使用排序缓冲区的初始大小（默认：`4096`）。

!!! tip
    使用配置属性 [spark.shuffle.sort.initialBufferSize](../configuration-properties.md#spark.shuffle.sort.initialBufferSize) 修改该缓冲区大小。

## <span id="mergeSpills"> 合并溢写文件 { #merging-spills }

```java
long[] mergeSpills(
  SpillInfo[] spills,
  File outputFile)
```

### <span id="mergeSpills-many-spills"> 多个溢写文件 { #many-spills }

有多个 `SpillInfos` 需要合并时，`mergeSpills` 在快速合并策略和[慢速合并策略](#mergeSpillsWithFileStream)之间选择。快速合并策略可以基于 [transferTo](#mergeSpillsWithTransferTo)，也可以基于 [fileStream](#mergeSpillsWithFileStream)。

mergeSpills 根据配置属性 [spark.shuffle.unsafe.fastMergeEnabled](../configuration-properties.md#spark.shuffle.unsafe.fastMergeEnabled) 决定是否考虑快速合并策略。

当配置属性 [spark.shuffle.compress](../configuration-properties.md#spark.shuffle.compress) 被禁用，或者 IO 压缩编解码器支持对拼接起来的压缩流进行解压时，才支持快速合并策略。

启用配置属性 [spark.shuffle.compress](../configuration-properties.md#spark.shuffle.compress) 时，`mergeSpills` 总是使用慢速合并策略。

如果启用并支持快速合并策略，启用了 [transferToEnabled](#transferToEnabled)，且禁用了加密，`mergeSpills` 会记录如下 DEBUG 日志，并执行 [mergeSpillsWithTransferTo](#mergeSpillsWithTransferTo)。

```text
Using transferTo-based fast merge
```

如果启用并支持快速合并策略，但没有启用 [transferToEnabled](#transferToEnabled) 或者启用了加密，`mergeSpills` 会记录如下 DEBUG 日志，并调用 [mergeSpillsWithFileStream](#mergeSpillsWithFileStream)（不使用压缩编解码器）。

```text
Using fileStream-based fast merge
```

对于慢速合并，`mergeSpills` 会记录如下 DEBUG 日志，并调用 [mergeSpillsWithFileStream](#mergeSpillsWithFileStream)（使用压缩编解码器）。

```text
Using slow merge
```

最后，`mergeSpills` 调用 [ShuffleWriteMetrics](#writeMetrics) 的 [decBytesWritten](../executor/ShuffleWriteMetrics.md#decBytesWritten) 和 [incBytesWritten](../executor/ShuffleWriteMetrics.md#incBytesWritten)，并返回分区长度数组。

### <span id="mergeSpills-one-spill"> 单个溢写文件 { #one-spill }

只有一个 `SpillInfo` 需要合并时，`mergeSpills` 只是把该溢写文件重命名为输出文件，并返回这个溢写文件的分区长度数组。

### <span id="mergeSpills-no-spills"> 没有溢写文件 { #no-spills }

没有 `SpillInfo` 需要合并时，`mergeSpills` 创建一个空的输出文件，并返回一个全为 ``0`` 的数组，其长度为 [Partitioner](#partitioner) 的 [numPartitions](../rdd/Partitioner.md#numPartitions)。

### <span id="mergeSpills-usage"> 用法 { #usage }

请求 `UnsafeShuffleWriter` [关闭内部资源并合并溢写文件](#closeAndWriteOutput)时会使用 `mergeSpills`。

### <span id="mergeSpillsWithTransferTo"> mergeSpillsWithTransferTo { #mergespillswithtransferto }

```java
long[] mergeSpillsWithTransferTo(
  SpillInfo[] spills,
  File outputFile)
```

`mergeSpillsWithTransferTo`……FIXME

调用 `UnsafeShuffleWriter` 的 [mergeSpills](#mergeSpills) 时，如果启用了 [transferToEnabled](#transferToEnabled) 标志且没有加密，会使用 `mergeSpillsWithTransferTo`。

## 内部方法 updatePeakMemoryUsed { #updatePeakMemoryUsed }

```java
void updatePeakMemoryUsed()
```

updatePeakMemoryUsed……FIXME

从 UnsafeShuffleWriter 获取[内存使用峰值](#getPeakMemoryUsedBytes)，以及请求它[关闭内部资源并合并溢写文件](#closeAndWriteOutput)时，会使用 updatePeakMemoryUsed。

## <span id="write"> 写入分区的键值记录 { #writing-key-value-records-of-partition }

```java
void write(
  Iterator<Product2<K, V>> records)
```

`write` 遍历某个 RDD 分区的输入记录序列，逐条执行 [insertRecordIntoSorter](#insertRecordIntoSorter)。所有记录处理完毕后，`write` [关闭内部资源并合并溢写文件](#closeAndWriteOutput)。

最后，`write` 请求 `ShuffleExternalSorter` [清理资源](ShuffleExternalSorter.md#cleanupResources)。

!!! caution

    FIXME

UnsafeShuffleWriter [写入某个分区的键值记录](#write)时，只需[把每条记录插入 ShuffleExternalSorter](#insertRecordIntoSorter)，然后[关闭内部资源并合并溢写文件](#closeAndWriteOutput)（这一步还会创建 [MapStatus](#mapStatus) 等）。

`write` 是 [ShuffleWriter](ShuffleWriter.md#write) 抽象的一部分。

## 停止 ShuffleWriter { #stop }

```java
Option<MapStatus> stop(
  boolean success)
```

`stop`……FIXME

调用 UnsafeShuffleWriter 的 [stop](#stop) 时，它会记录执行内存峰值指标，并返回调用 [write](#write) 时创建的 [mapStatus](#mapStatus)。

`stop` 是 [ShuffleWriter](ShuffleWriter.md#stop) 抽象的一部分。

## 把记录插入 ShuffleExternalSorter { #insertRecordIntoSorter }

```java
void insertRecordIntoSorter(
  Product2<K, V> record)
```

insertRecordIntoSorter 要求 [ShuffleExternalSorter](#sorter) 可用。

insertRecordIntoSorter 请求 [MyByteArrayOutputStream](#serBuffer) 重置，即丢弃输出流中当前累积的所有输出，并复用已分配的缓冲区空间。

insertRecordIntoSorter 请求 [SerializationStream](#serOutputStream) 写出该记录（写入[键](../serializer/SerializationStream.md#writeKey)和[值](../serializer/SerializationStream.md#writeValue)），然后 [flush](../serializer/SerializationStream.md#flush)。

<span id="insertRecordIntoSorter-serializedRecordSize"></span>
insertRecordIntoSorter 从 [MyByteArrayOutputStream](#serBuffer) 获取缓冲区的长度。

<span id="insertRecordIntoSorter-partitionId"></span>
insertRecordIntoSorter 从 [Partitioner](#partitioner) 获取给定记录（按其键）所属的[分区](../rdd/Partitioner.md#getPartition)。

最后，insertRecordIntoSorter 请求 [ShuffleExternalSorter](#sorter) 以字节数组的形式[插入](ShuffleExternalSorter.md#insertRecord) [MyByteArrayOutputStream](#serBuffer) 中的数据，同时传入[长度](#insertRecordIntoSorter-serializedRecordSize)和[分区](#insertRecordIntoSorter-partitionId)。

请求 UnsafeShuffleWriter [写入记录](#write)时会使用 insertRecordIntoSorter。

## <span id="closeAndWriteOutput"> 关闭并写入输出（合并溢写文件） { #closing-and-writing-output-merging-spill-files }

```java
void closeAndWriteOutput()
```

`closeAndWriteOutput` 断言 [ShuffleExternalSorter](#sorter) 已经创建（不为 ``null``）。

`closeAndWriteOutput` [更新内存使用峰值](#updatePeakMemoryUsed)。

`closeAndWriteOutput` 移除对 [ByteArrayOutputStream](#serBuffer) 和 [SerializationStream](#serOutputStream) 这两个输出流的引用（把它们设为 ``null``）。

`closeAndWriteOutput` 请求 [ShuffleExternalSorter](#sorter) [关闭并返回溢写元数据](ShuffleExternalSorter.md#closeAndGetSpills)。

`closeAndWriteOutput` 移除对 [ShuffleExternalSorter](#sorter) 的引用（把它设为 ``null``）。

`closeAndWriteOutput` 从 [IndexShuffleBlockResolver](#shuffleBlockResolver) 获取 [shuffle](#shuffleId) ID 和 [map](#mapId) ID 对应的[输出数据文件](IndexShuffleBlockResolver.md#getDataFile)。

<span id="closeAndWriteOutput-partitionLengths"></span><span id="closeAndWriteOutput-tmp"></span>
closeAndWriteOutput 在数据输出文件所在的目录中创建一个临时文件，用它来[合并溢写文件](#mergeSpills)，得到一个分区长度数组。随后删除所有溢写文件。

closeAndWriteOutput 请求 [IndexShuffleBlockResolver](#shuffleBlockResolver) 使用 [shuffle](#shuffleId) ID 和 [map](#mapId) ID、[分区长度数组](#closeAndWriteOutput-partitionLengths)以及[临时输出数据文件](#closeAndWriteOutput-tmp)，[写入 shuffle 索引文件和数据文件](IndexShuffleBlockResolver.md#writeIndexFileAndCommit)。

最后，closeAndWriteOutput 使用[本地 BlockManager 的位置](../storage/BlockManager.md#shuffleServerId)和[分区长度数组](#closeAndWriteOutput-partitionLengths)创建一个 [MapStatus](../scheduler/MapStatus.md)。

如果删除溢写文件时出现问题，closeAndWriteOutput 会记录如下 ERROR 日志：

```text
Error while deleting spill file [path]
```

如果删除[临时输出数据文件](#closeAndWriteOutput-tmp)时出现问题，closeAndWriteOutput 会记录如下 ERROR 日志：

```text
Error while deleting temp file [path]
```

请求 `UnsafeShuffleWriter` [写入记录](#write)时会使用 `closeAndWriteOutput`。

## 获取内存使用峰值 { #getPeakMemoryUsedBytes }

```java
long getPeakMemoryUsedBytes()
```

getPeakMemoryUsedBytes 只是执行 [updatePeakMemoryUsed](#updatePeakMemoryUsed)，并返回内部字段 [peakMemoryUsedBytes](#peakMemoryUsedBytes)。

调用 UnsafeShuffleWriter 的 [stop](#stop) 时会使用 getPeakMemoryUsedBytes。

## 打开 UnsafeShuffleWriter 及其缓冲区 { #open }

```java
void open()
```

open 要求当前没有可用的 [ShuffleExternalSorter](#sorter)。

open 创建一个 [ShuffleExternalSorter](ShuffleExternalSorter.md)。

open 创建一个容量为 [1M](#DEFAULT_INITIAL_SER_BUFFER_SIZE) 的[序列化缓冲区](#serBuffer)。

open 从 [SerializerInstance](#serializer) 获取一个写入 [serBuffer](#serBuffer) 的 [SerializationStream](../serializer/SerializerInstance.md#serializeStream)，在内部以 [serOutputStream](#serOutputStream) 引用保存。

[创建](#creating-instance) UnsafeShuffleWriter 时会使用 open。

## 日志 { #logging }

为 `org.apache.spark.shuffle.sort.UnsafeShuffleWriter` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.shuffle.sort.UnsafeShuffleWriter=ALL
```

参见[日志](../spark-logging.md)。

## 内部属性 { #internal-properties }

### <span id="mapStatus"> MapStatus { #mapstatus }

[MapStatus](../scheduler/MapStatus.md)

在请求 UnsafeShuffleWriter [关闭内部资源并合并溢写文件](#closeAndWriteOutput)时创建（使用 [BlockManager](#blockManager) 的 [BlockManagerId](../storage/BlockManagerId.md) 和 `partitionLengths`）

在调用 UnsafeShuffleWriter 的 [stop](#stop) 时返回

### <span id="partitioner"> Partitioner { #partitioner }

[Partitioner](../rdd/Partitioner.md)（即 [SerializedShuffleHandle](#handle) 的 [ShuffleDependency](BaseShuffleHandle.md#dependency) 所用的 Partitioner）

UnsafeShuffleWriter 执行以下操作时会使用它：

* [open](#open)（并使用给定的[分区数](../rdd/Partitioner.md#numPartitions)创建 [ShuffleExternalSorter](ShuffleExternalSorter.md)）

* [insertRecordIntoSorter](#insertRecordIntoSorter)（并获取[键所属的分区](../rdd/Partitioner.md#getPartition)）

* [mergeSpills](#mergeSpills)、[mergeSpillsWithFileStream](#mergeSpillsWithFileStream) 和 [mergeSpillsWithTransferTo](#mergeSpillsWithTransferTo)（根据[分区数](../rdd/Partitioner.md#numPartitions)创建分区长度数组）

### <span id="peakMemoryUsedBytes"> 内存使用峰值 { #peak-memory-used }

内存使用峰值（以字节为单位），只在 [updatePeakMemoryUsed](#updatePeakMemoryUsed) 中更新（调用 [ShuffleExternalSorter](#sorter) 的 [getPeakMemoryUsedBytes](ShuffleExternalSorter.md#getPeakMemoryUsedBytes) 获取内存使用峰值之后）

使用 [getPeakMemoryUsedBytes](#getPeakMemoryUsedBytes) 访问当前值

### <span id="serBuffer"> 存放序列化数据的 ByteArrayOutputStream { #bytearrayoutputstream-for-serialized-data }

存放序列化数据的 [java.io.ByteArrayOutputStream]({{ java.api }}/java/io/ByteArrayOutputStream.html)（数据写入一个初始大小为 [1MB](#DEFAULT_INITIAL_SER_BUFFER_SIZE) 的字节数组）

UnsafeShuffleWriter 执行以下操作时会使用它：

* [open](#open)（并创建内部的 [SerializationStream](#serOutputStream)）

* [insertRecordIntoSorter](#insertRecordIntoSorter)

在请求[关闭内部资源并合并溢写文件](#closeAndWriteOutput)时销毁（设为 `null`）。

### serializer { #serializer }

[SerializerInstance](../serializer/SerializerInstance.md)（由 [SerializedShuffleHandle](#handle) 对应的 [ShuffleDependency](BaseShuffleHandle.md#dependency) 所用的 [Serializer](../rdd/ShuffleDependency.md#serializer) 创建的新实例）

只在调用 UnsafeShuffleWriter 的 [open](#open)（并创建 [SerializationStream](#serOutputStream)）时使用

### serOutputStream { #serOutputStream }

[SerializationStream](../serializer/SerializationStream.md)（请求 [SerializerInstance](#serializer) 以 [ByteArrayOutputStream](#serBuffer) 为参数执行 [serializeStream](../serializer/SerializerInstance.md#serializeStream) 时创建）

调用 UnsafeShuffleWriter 的 [insertRecordIntoSorter](#insertRecordIntoSorter) 时使用

在请求[关闭内部资源并合并溢写文件](#closeAndWriteOutput)时销毁（设为 `null`）。

### <span id="shuffleId"> Shuffle ID { #shuffle-id }

[SerializedShuffleHandle](#handle) 的 [ShuffleDependency](BaseShuffleHandle.md#dependency) 的 [Shuffle ID](../rdd/ShuffleDependency.md#shuffleId)

只在请求[关闭内部资源并合并溢写文件](#closeAndWriteOutput)时使用

### writeMetrics

[TaskContext](#taskContext) 的 [TaskMetrics](../scheduler/TaskContext.md#taskMetrics) 中的 [ShuffleWriteMetrics](../executor/ShuffleWriteMetrics.md)

UnsafeShuffleWriter 执行以下操作时会使用它：

* [open](#open)（并创建 [ShuffleExternalSorter](#sorter)）

* [mergeSpills](#mergeSpills)

* [mergeSpillsWithFileStream](#mergeSpillsWithFileStream)

* [mergeSpillsWithTransferTo](#mergeSpillsWithTransferTo)
