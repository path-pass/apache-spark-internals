# ExternalSorter { #externalsorter }

`ExternalSorter` 是一种以 `WritablePartitionedPairCollection` 为集合类型的 [Spillable](Spillable.md)。该集合存储键类型为 K、值类型为 C 的键值对。

`ExternalSorter[K, V, C]` 是一个参数化类型，其中 `K` 表示键的类型，`V` 表示值的类型，`C` 表示（部分）合并值的类型。

`ExternalSorter` 用于以下场景：

* [SortShuffleWriter](SortShuffleWriter.md#sorter) 写入记录
* [BlockStoreShuffleReader](BlockStoreShuffleReader.md) 读取记录（指定了键的排序规则时）

## 创建实例 { #creating-instance }

创建 `ExternalSorter` 需要以下参数：

* <span id="context"> [TaskContext](../scheduler/TaskContext.md)
* <span id="aggregator"> 可选的 [Aggregator](../rdd/Aggregator.md)（默认：未定义）
* <span id="partitioner"> 可选的 [Partitioner](../rdd/Partitioner.md)（默认：未定义）
* <span id="ordering"> 可选的键排序规则 `Ordering`（[Scala]({{ scala.api }}/scala/math/Ordering.html)）（默认：未定义）
* <span id="serializer"> [Serializer](../serializer/Serializer.md)（默认：[Serializer](../SparkEnv.md#serializer)）

以下情况会创建 `ExternalSorter`：

* 请求 `BlockStoreShuffleReader` 为 reduce 任务[读取记录](BlockStoreShuffleReader.md#read)时
* 请求 `SortShuffleWriter` [写入记录](SortShuffleWriter.md#write)时（根据 [map 端部分聚合标志](../rdd/ShuffleDependency.md#mapSideCombine)，创建 `ExternalSorter[K, V, C]` 或 `ExternalSorter[K, V, V]`）

## <span id="insertAll"> 插入记录 { #inserting-records }

```scala
insertAll(
  records: Iterator[Product2[K, V]]): Unit
```

[创建 ExternalSorter](#creating-instance) 时，可以指定可选的 [Aggregator](#aggregator)。`insertAll` 会根据[指定了](#insertAll-shouldCombine)和[未指定](#insertAll-no-aggregator)这两种情况分别处理。

`insertAll` 立即取出所有记录，把给定的记录迭代器物化。

### <span id="insertAll-shouldCombine"> 指定了 map 端聚合器 { #map-side-aggregator-specified }

给定了 [Aggregator](#aggregator) 时，`insertAll` 根据 `Aggregator` 的 [mergeValue](../rdd/Aggregator.md#mergeValue) 和 [createCombiner](../rdd/Aggregator.md#createCombiner) 函数创建一个更新函数。

对每条记录，`insertAll` 都会[增加内部的已读计数器](Spillable.md#addElementsRead)。

`insertAll` 请求 [PartitionedAppendOnlyMap](#map) 使用更新函数，对键执行 `changeValue`。这里的键由当前记录的键所属的[分区](#getPartition)和键本身组成，即 `(partition, key)`。

最后，`insertAll` 将 `usingMap` 标志设为 `true`，并[在必要时把内存集合溢写到磁盘](#maybeSpillCollection)，该标志表示更新的是 [PartitionedAppendOnlyMap](#map)。

### <span id="insertAll-no-aggregator"> 未指定 map 端聚合器 { #no-map-side-aggregator-specified }

没有给定 [Aggregator](#aggregator) 时，`insertAll` 遍历所有记录，改用 [PartitionedPairBuffer](#buffer)。

对每条记录，`insertAll` 都会[增加内部的已读计数器](Spillable.md#addElementsRead)。

`insertAll` 请求 [PartitionedPairBuffer](#buffer) 插入当前记录的键所属的[分区](#getPartition)、键本身以及当前记录的值。

最后，`insertAll` 将 `usingMap` 标志设为 `false`，并[在必要时把内存集合溢写到磁盘](#maybeSpillCollection)，因为这次更新的是 [PartitionedPairBuffer](#buffer)，而不是 [PartitionedAppendOnlyMap](#map)。

### <span id="maybeSpillCollection"> 把内存集合溢写到磁盘 { #spilling-in-memory-collection-to-disk }

```scala
maybeSpillCollection(
  usingMap: Boolean): Unit
```

`maybeSpillCollection` 根据输入的 `usingMap` 标志分别处理，该标志指定使用的[内存集合](#in-memory-collection)是 [PartitionedAppendOnlyMap](#map) 还是 [PartitionedPairBuffer](#buffer)。

`maybeSpillCollection` 请求集合估算自身大小（以字节为单位）；只要估算值大于当前记录的值，就把它记为 [peakMemoryUsedBytes](#peakMemoryUsedBytes) 指标。

`maybeSpillCollection` [在必要时把集合溢写到磁盘](Spillable.md#maybeSpill)。如果发生了溢写，`maybeSpillCollection` 会创建一个新的集合（新的 `PartitionedAppendOnlyMap` 或新的 `PartitionedPairBuffer`）。

### <span id="insertAll-usage"> 用法 { #usage }

以下情况会使用 `insertAll`：

* 请求 `SortShuffleWriter` [写入记录](SortShuffleWriter.md#write)时（根据 [map 端部分聚合标志](../rdd/ShuffleDependency.md#mapSideCombine)，使用 `ExternalSorter[K, V, C]` 或 `ExternalSorter[K, V, V]`）
* 请求 `BlockStoreShuffleReader` [读取记录](BlockStoreShuffleReader.md#read)时（指定了键的排序规则时）

## <span id="in-memory-collection"><span id="buffer"><span id="map"> 记录的内存集合 { #in-memory-collections-of-records }

在[溢写到磁盘](#spill)之前，`ExternalSorter` 使用 `PartitionedPairBuffer` 或 `PartitionedAppendOnlyMap` 在内存中存放记录。

如果[创建](#creating-instance)时没有指定 [Aggregator](#aggregator)，`ExternalSorter` 使用 `PartitionedPairBuffer`；否则使用 `PartitionedAppendOnlyMap`。

`ExternalSorter` 在执行 [insertAll](#insertAll) 时把记录插入这些集合。

`ExternalSorter` [在必要时把内存集合溢写到磁盘](#maybeSpillCollection)，[如果确实溢写了](Spillable.md#maybeSpill)，就创建一个新的集合。

调用 `ExternalSorter` 的 [forceSpill](#forceSpill) 和 [stop](#stop) 时，它会释放这些集合（设为 `null`）。之后由 JVM 垃圾回收器负责把它们从内存中彻底清除。

## <span id="peakMemoryUsedBytes"><span id="_peakMemoryUsedBytes"> 内存集合的峰值大小 { #peak-size-of-in-memory-collection }

每当请求 `ExternalSorter` [在必要时把内存集合溢写到磁盘](#maybeSpillCollection)时，它都会跟踪[内存集合](#in-memory-collection)的峰值大小（以字节为单位）。

以下情况会使用该峰值大小：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](BlockStoreShuffleReader.md#read)时（指定了排序规则时）
* 调用 `ExternalSorter` 的 [writePartitionedMapOutput](#writePartitionedMapOutput) 时

## <span id="spills"> 溢写文件 { #spills }

```scala
spills: ArrayBuffer[SpilledFile]
```

[创建](#creating-instance) `ExternalSorter` 时，会创建存放 [SpilledFile](#SpilledFile) 的内部缓冲区 `spills`。

调用 `ExternalSorter` 的 [spill](#spill) 时，会添加一个新的 `SpilledFile`。

!!! note
    `spills` 中没有元素，说明只有内存中的数据。

调用 `ExternalSorter` 的 [stop](#stop) 时，会从磁盘上实际删除 `SpilledFile` 对应的文件，并清空 `spills` 缓冲区。

调用 `ExternalSorter` 的 [partitionedIterator](#partitionedIterator) 时，它会使用 `spills` 缓冲区。

### <span id="numSpills"> 溢写文件数 { #number-of-spills }

```scala
numSpills: Int
```

`numSpills` 是该排序器执行[溢写](#spill)时生成的[溢写文件](#spills)数。

### <span id="SpilledFile"> SpilledFile { #spilledfile }

`SpilledFile` 是溢写文件的元数据：

* <span id="SpilledFile-file"> `File`([Java]({{ java.api }}/java/io/File.html))
* <span id="SpilledFile-blockId"> [BlockId](../storage/BlockId.md)
* <span id="SpilledFile-serializerBatchSizes"> 序列化器批次大小（`Array[Long]`）
* <span id="SpilledFile-elementsPerPartition"> 每个分区的元素数（`Array[Long]`）

## <span id="spill"> 把数据溢写到磁盘 { #spilling-data-to-disk }

```scala
spill(
  collection: WritablePartitionedPairCollection[K, C]): Unit
```

`spill` 是 [Spillable](Spillable.md#spill) 抽象的一部分。

`spill` 从给定的 `WritablePartitionedPairCollection` 获取一个破坏性的 `WritablePartitionedIterator`。

`spill` 以这个破坏性的 `WritablePartitionedIterator` 为参数执行 [spillMemoryIteratorToDisk](#spillMemoryIteratorToDisk)，得到一个 [SpilledFile](#SpilledFile)。

最后，`spill` 把该 `SpilledFile` 添加到内部缓冲区 [spills](#spills) 中。

### <span id="spillMemoryIteratorToDisk"> spillMemoryIteratorToDisk { #spillmemoryiteratortodisk }

```scala
spillMemoryIteratorToDisk(
  inMemoryIterator: WritablePartitionedIterator): SpilledFile
```

`spillMemoryIteratorToDisk`……FIXME

以下情况会使用 `spillMemoryIteratorToDisk`：

* 调用 `ExternalSorter` 的 [spill](#spill) 时
* 调用 `SpillableIterator` 的 `spill` 时

## <span id="partitionedIterator"> partitionedIterator { #partitionediterator }

```scala
partitionedIterator: Iterator[(Int, Iterator[Product2[K, C]])]
```

`partitionedIterator`……FIXME

以下情况会使用 `partitionedIterator`：

* 从 `ExternalSorter` 获取 [iterator](#iterator)，以及调用它的 [writePartitionedMapOutput](#writePartitionedMapOutput) 时

## <span id="writePartitionedMapOutput"> writePartitionedMapOutput { #writepartitionedmapoutput }

```scala
writePartitionedMapOutput(
  shuffleId: Int,
  mapId: Long,
  mapOutputWriter: ShuffleMapOutputWriter): Unit
```

`writePartitionedMapOutput`……FIXME

以下情况会使用 `writePartitionedMapOutput`：

* 请求 `SortShuffleWriter` [写入记录](SortShuffleWriter.md#write)时

## <span id="iterator"> 迭代器 { #iterator }

```scala
iterator: Iterator[Product2[K, C]]
```

`iterator` 关闭 [isShuffleSort](#isShuffleSort) 标志（`false`）。

`iterator` 执行 [partitionedIterator](#partitionedIterator)，并只取每个二元组的第二个元素，即合并后的值。

以下情况会使用 `iterator`：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的记录](BlockStoreShuffleReader.md#read)时

## <span id="stop"> 停止 ExternalSorter { #stopping-externalsorter }

```scala
stop(): Unit
```

`stop`……FIXME

以下情况会使用 `stop`：

* 请求 `BlockStoreShuffleReader` [读取记录](BlockStoreShuffleReader.md#read)时（指定了排序规则时）
* 调用 `SortShuffleWriter` 的 [stop](SortShuffleWriter.md#stop) 时

## 日志 { #logging }

为 `org.apache.spark.util.collection.ExternalSorter` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.util.collection.ExternalSorter=ALL
```

参见[日志](../spark-logging.md)。
