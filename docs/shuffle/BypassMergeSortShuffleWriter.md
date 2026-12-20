# BypassMergeSortShuffleWriter { #bypassmergesortshufflewriter }

`BypassMergeSortShuffleWriter&lt;K, V&gt;` 是一种 [ShuffleWriter](ShuffleWriter.md)，供 [ShuffleMapTask](../scheduler/ShuffleMapTask.md) [把记录写入同一个 shuffle 数据块的数据文件](#write)。

![BypassMergeSortShuffleWriter 与 DiskBlockObjectWriter](../images/shuffle/BypassMergeSortShuffleWriter-write.png)

## 创建实例 { #creating-instance }

创建 `BypassMergeSortShuffleWriter` 需要以下参数：

* <span id="blockManager"> [BlockManager](../storage/BlockManager.md)
* <span id="handle"> [BypassMergeSortShuffleHandle](BypassMergeSortShuffleHandle.md)（键类型为 `K`，值类型为 `V`）
* <span id="mapId"> Map ID
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="writeMetrics"> [ShuffleWriteMetricsReporter](ShuffleWriteMetricsReporter.md)
* <span id="shuffleExecutorComponents"> `ShuffleExecutorComponents`

以下情况会创建 `BypassMergeSortShuffleWriter`：

* 从 `SortShuffleManager` 获取与 [BypassMergeSortShuffleHandle](#handle) 对应的 [ShuffleWriter](SortShuffleManager.md#getWriter) 时

## <span id="partitionWriters"> DiskBlockObjectWriter { #diskblockobjectwriters }

```java
DiskBlockObjectWriter[] partitionWriters
```

`BypassMergeSortShuffleWriter` 为 [Partitioner](#partitioner) 确定的每个[分区](#numPartitions)使用一个 [DiskBlockObjectWriter](../storage/DiskBlockObjectWriter.md)。

[把记录写入 shuffle 文件](#write)时，`BypassMergeSortShuffleWriter` 会断言此前没有创建过 `partitionWriters`。

[写入](#write)时，`BypassMergeSortShuffleWriter` 从 [BlockManager](#blockManager) 获取与 [Partitioner](#partitioner) 的[分区](#numPartitions)数相同数量的 [DiskBlockObjectWriter](../storage/BlockManager.md#getDiskWriter)。

[写入](#write)时，`BypassMergeSortShuffleWriter` 根据记录的键从 [Partitioner](#partitioner) 获取[分区](../rdd/Partitioner.md#getPartition)，找到该分区对应的 `DiskBlockObjectWriter`，请求它[写出该分区的记录](../storage/DiskBlockObjectWriter.md#write)。所有记录都写入各自的 shuffle 文件后，会调用这些 `DiskBlockObjectWriter` 的 [commitAndGet](../storage/DiskBlockObjectWriter.md#commitAndGet)。

`BypassMergeSortShuffleWriter` 在[写出分区数据](#writePartitionedData)时使用这些分区写入器，最后移除对它们的引用（置为 `null`）。

换句话说，[写出分区数据](#writePartitionedData)之后，内部注册表 `partitionWriters` 为 `null`。

`BypassMergeSortShuffleWriter` 完成以下操作后，内部注册表 `partitionWriters` 会变为 `null`：

* [写出分区数据](#writePartitionedData)
* [停止](#stop)

## <span id="shuffleBlockResolver"> IndexShuffleBlockResolver { #indexshuffleblockresolver }

`BypassMergeSortShuffleWriter` 在[创建](#creating-instance)时会得到一个 [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)。

`BypassMergeSortShuffleWriter` 在[写出记录](#write)时使用 `IndexShuffleBlockResolver`（调用 [writeIndexFileAndCommit](IndexShuffleBlockResolver.md#writeIndexFileAndCommit) 和 [getDataFile](IndexShuffleBlockResolver.md#getDataFile)）。

## <span id="serializer"> Serializer { #serializer }

创建时，`BypassMergeSortShuffleWriter` 从给定 [BypassMergeSortShuffleHandle](#handle) 所关联的 [ShuffleDependency](BaseShuffleHandle.md#dependency) 获取 [Serializer](../rdd/ShuffleDependency.md#serializer)。

`BypassMergeSortShuffleWriter` 创建一个新的 `Serializer` 实例，用于[写出记录](#write)。

## 配置属性 { #configuration-properties }

### <span id="fileBufferSize"><span id="spark.shuffle.file.buffer"> spark.shuffle.file.buffer { #sparkshufflefilebuffer }

`BypassMergeSortShuffleWriter` 使用配置属性 [spark.shuffle.file.buffer](../configuration-properties.md#spark.shuffle.file.buffer) 来……FIXME

### <span id="transferToEnabled"><span id="spark.file.transferTo"> spark.file.transferTo { #sparkfiletransferto }

BypassMergeSortShuffleWriter 根据配置属性 [spark.file.transferTo](../configuration-properties.md#spark.file.transferTo) 控制在[写入分区文件](#writePartitionedFile)时是否使用 Java New I/O。

## <span id="write"> 把记录写入 Shuffle 文件 { #writing-out-records-to-shuffle-file }

```scala
void write(
  Iterator<Product2<K, V>> records)
```

`write` 是 [ShuffleWriter](ShuffleWriter.md#write) 抽象的一部分。

`write` 创建一个新的 [Serializer](#serializer) 实例。

`write` 初始化内部注册表 [partitionWriters](#partitionWriters) 和 [partitionWriterSegments](#partitionWriterSegments)（分别为[每个分区](#numPartitions)保存 [DiskBlockObjectWriter](../storage/DiskBlockObjectWriter.md) 和 FileSegment）。

`write` 从 [BlockManager](#blockManager) 获取 [DiskBlockManager](../storage/BlockManager.md#diskBlockManager)，然后，`write` 为[每个分区](#numPartitions)从中获取一个 [shuffle 数据块 ID 及对应文件](../storage/DiskBlockManager.md#createTempShuffleBlock)。`write`（使用 [BlockManager](#blockManager)）为该 shuffle 数据块创建一个 [DiskBlockObjectWriter](../storage/BlockManager.md#getDiskWriter)。`write` 将对 `DiskBlockObjectWriters` 的引用保存到内部注册表 [partitionWriters](#partitionWriters) 中。

创建完所有 `DiskBlockObjectWriters` 后，`write` 请求 [ShuffleWriteMetrics](#writeMetrics) [增加 shuffle 写入时间指标](../executor/ShuffleWriteMetrics.md#incWriteTime)。

对每条记录（一个键值对），write 根据键从 [Partitioner](#partitioner) 获取[分区 ID](../rdd/Partitioner.md#getPartition)。然后以这个分区 ID 为下标，在 [DiskBlockObjectWriter](#partitionWriters) 中找到对应的分区写入器，[把当前记录写入数据块文件](../storage/DiskBlockObjectWriter.md#write)。

所有记录都写入各自的数据块文件后，write 对每个 [DiskBlockObjectWriter](#partitionWriters) 执行以下操作：

1. 请求 `DiskBlockObjectWriter` [提交并返回 shuffle 数据块对应的 FileSegment](../storage/DiskBlockObjectWriter.md#commitAndGet)

1. 将对 `FileSegments` 的引用保存到内部注册表 [partitionWriterSegments](#partitionWriterSegments) 中

1. 调用 `DiskBlockObjectWriter` 的 [close](../storage/DiskBlockObjectWriter.md#close)

!!! note
    此时，所有记录都已保存在本地磁盘上的 shuffle 数据块文件中，并按键分布到各个数据块文件里。

`write` 从 [IndexShuffleBlockResolver](#shuffleBlockResolver) 获取该 [shuffle](#shuffleId) 和 [map ID](#mapId) 的 [shuffle 文件](IndexShuffleBlockResolver.md#getDataFile)。

`write` 根据 shuffle 文件的名称创建一个临时文件，并[把所有按分区划分的 shuffle 文件写入其中](#writePartitionedFile)。每个分区 shuffle 文件的大小保存在内部注册表 [partitionLengths](#partitionLengths) 中。

!!! note
    此时，所有按分区划分的 shuffle 数据块文件已合并为一个 map shuffle 数据文件。

`write` 请求 [IndexShuffleBlockResolver](#shuffleBlockResolver) 使用 [partitionLengths](#partitionLengths) 和临时 shuffle 输出文件，为该 [shuffle](#shuffleId) 和 [map ID](#mapId) [写入 shuffle 索引文件和数据文件](IndexShuffleBlockResolver.md#writeIndexFileAndCommit)。

`write` 返回一个 [shuffle map 输出状态](../scheduler/MapStatus.md)（包含 [shuffle 服务器 ID](../storage/BlockManager.md#shuffleServerId) 和 [partitionLengths](#partitionLengths)）。

### <span id="write-no-records"> 没有记录 { #no-records }

没有要写出的记录时，`write` 把内部数组 [partitionLengths](#partitionLengths)（大小为 [numPartitions](#numPartitions)）的所有元素初始化为 0。

`write` 请求 [IndexShuffleBlockResolver](#shuffleBlockResolver) [写入 shuffle 索引文件和数据文件](IndexShuffleBlockResolver.md#writeIndexFileAndCommit)，与有记录要写时的区别在于，`dataTmp` 参数直接为 `null`。

`write` 设置内部的 `mapStatus`（包含所用 [BlockManager](../storage/BlockManager.md) 的地址和 [partitionLengths](#partitionLengths)）。

### <span id="write-requirements"> 前提条件 { #requirements }

`write` 要求当前不存在 [DiskBlockObjectWriter](#partitionWriters)。

### <span id="writePartitionedData"> 写出分区数据 { #writing-out-partitioned-data }

```java
long[] writePartitionedData(
  ShuffleMapOutputWriter mapOutputWriter)
```

`writePartitionedData` 确保 [DiskBlockObjectWriter](#partitionWriters) 可用（`partitionWriters != null`）。

对[每个分区](#numPartitions)，`writePartitionedData` 从 [FileSegment](#partitionWriterSegments) 中取出分区文件。只有分区文件存在时，`writePartitionedData` 才会从给定的 [ShuffleMapOutputWriter](ShuffleMapOutputWriter.md) 获取一个 [ShufflePartitionWriter](ShuffleMapOutputWriter.md#getPartitionWriter)，并写出分区数据。最后，`writePartitionedData` 删除该文件。

`writePartitionedData` 请求 [ShuffleWriteMetricsReporter](#writeMetrics) [增加写入时间](ShuffleWriteMetricsReporter.md#incWriteTime)。

最后，`writePartitionedData` 调用 `ShuffleMapOutputWriter` 的 [commitAllPartitions](ShuffleMapOutputWriter.md#commitAllPartitions)，并返回 map 输出文件中每个分区的大小。

## <span id="copyStream"> 在输入流之间复制原始字节 { #copying-raw-bytes-between-input-streams }

```scala
copyStream(
  in: InputStream,
  out: OutputStream,
  closeStreams: Boolean = false,
  transferToEnabled: Boolean = false): Long
```

copyStream 根据 `in` 和 `out` 流的类型分两种情况处理，即它们是否都是 `FileInputStream` 且启用了输入标志 `transferToEnabled`。

如果两者都是 `FileInputStream` 且启用了 `transferToEnabled`，copyStream 会获取它们的 `FileChannels`，把字节从输入文件传输到输出文件，并统计实际传输的字节数（可能为零）。

NOTE: copyStream 使用 Java 的 {java-javadoc-url}/java/nio/channels/FileChannel.html[java.nio.channels.FileChannel] 管理文件通道。

如果 `in` 和 `out` 输入流不都是 `FileInputStream`，或者关闭了 `transferToEnabled` 标志（默认），copyStream 会从 `in` 读取数据写入 `out`，并统计写入的字节数。

copyStream 可以选择关闭 `in` 和 `out` 流：是否关闭由输入参数 `closeStreams` 决定，默认不关闭。

NOTE: <<writePartitionedFile, BypassMergeSortShuffleWriter 把记录写入同一个 shuffle 数据块的数据文件>>时（以及其他一些地方）会使用 `Utils.copyStream`。

!!! tip
    访问 [JSR 51: New I/O APIs for the Java Platform](https://jcp.org/jsr/detail/51.jsp) 官网，并阅读 [java.nio 包]({{ java.api }}/java/nio/package-summary.html)的文档。

## <span id="stop"> 停止 ShuffleWriter { #stopping-shufflewriter }

```java
Option<MapStatus> stop(
  boolean success)
```

`stop`……FIXME

`stop` 是 [ShuffleWriter](ShuffleWriter.md#stop) 抽象的一部分。

## <span id="partitionLengths"> 分区长度临时数组 { #temporary-array-of-partition-lengths }

```java
long[] partitionLengths
```

记录[写入 shuffle 系统](#write)后得到的分区长度临时数组。

每次 `BypassMergeSortShuffleWriter` [写出记录](#write)时都会初始化（之后传给 [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md#writeIndexFileAndCommit)）。`IndexShuffleBlockResolver` 处理完成后，使用该数组初始化内部属性 [mapStatus](#mapStatus)。

## 日志 { #logging }

为 `org.apache.spark.shuffle.sort.BypassMergeSortShuffleWriter` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.shuffle.sort.BypassMergeSortShuffleWriter=ALL
```

参见[日志](../spark-logging.md)。

## 内部属性 { #internal-properties }

### <span id="numPartitions"> numPartitions { #numpartitions }

### <span id="partitionWriterSegments"> partitionWriterSegments { #partitionwritersegments }

### <span id="mapStatus"> mapStatus { #mapstatus }

[BypassMergeSortShuffleWriter 停止时返回](#stop)的 [MapStatus](../scheduler/MapStatus.md)

每次 `BypassMergeSortShuffleWriter` [写出记录](#write)时初始化。

[BypassMergeSortShuffleWriter 停止](#stop)时，如果 `success` 为 `true`，就用它判断[是否写入了记录](#write)；如果写入过记录，就[返回该状态](#stop)。
