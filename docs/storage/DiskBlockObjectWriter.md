# DiskBlockObjectWriter { #diskblockobjectwriter }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`DiskBlockObjectWriter` 是 [BlockManager](BlockManager.md#getDiskWriter) 的磁盘写入器。

`DiskBlockObjectWriter` 是 [BlockManager](BlockManager.md#getDiskWriter) 提供的一种 `OutputStream`（[Java]({{ java.api }}/java/io/OutputStream.html)），用于[将数据块写入磁盘](#write)。

以下情况会使用 `DiskBlockObjectWriter`：

* 从 `BypassMergeSortShuffleWriter` 获取[分区写入器](../shuffle/BypassMergeSortShuffleWriter.md#partitionWriters)时

* 从 `UnsafeSorterSpillWriter` 获取[分区写入器](../memory/UnsafeSorterSpillWriter.md)时

* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时

* 调用 `ExternalSorter` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalSorter.md#spillMemoryIteratorToDisk) 时

## 创建实例 { #creating-instance }

创建 `DiskBlockObjectWriter` 需要以下参数：

* <span id="file"> `File` ([Java]({{ java.api }}/java/io/File.html))
* <span id="serializerManager"> [SerializerManager](../serializer/SerializerManager.md)
* <span id="serializerInstance"> [SerializerInstance](../serializer/SerializerInstance.md)
* [缓冲区大小](#bufferSize)
* <span id="syncWrites"> `syncWrites` 标志，取自配置属性 [spark.shuffle.sync](../configuration-properties.md#spark.shuffle.sync)
* <span id="writeMetrics"> [ShuffleWriteMetricsReporter](../shuffle/ShuffleWriteMetricsReporter.md)
* <span id="blockId"> [BlockId](BlockId.md)（默认值：`null`）

以下情况会创建 `DiskBlockObjectWriter`：

* 从 `BlockManager` 获取[磁盘写入器](BlockManager.md#getDiskWriter)时

### <span id="bufferSize"> 缓冲区大小 { #buffer-size }

[创建](#creating-instance) `DiskBlockObjectWriter` 时会传入缓冲区大小。

缓冲区大小由 [BlockManager](BlockManager.md#getDiskWriter) 指定。大多数情况下取自配置属性 [spark.shuffle.file.buffer](../configuration-properties.md#spark.shuffle.file.buffer)，少数情况下硬编码为 `32k`，而这实际上就是该属性的默认值。

这里的缓冲区大小指的就是 [BufferedOutputStream](#mcs) 的缓冲区大小。

## <span id="objOut"> SerializationStream { #serializationstream }

`DiskBlockObjectWriter` 管理一个用于[写出键值记录](#write)的 [SerializationStream](../serializer/SerializationStream.md)：

* 调用 [open](#open) 时打开它

* 调用 [commitAndGet](#commitAndGet) 时关闭它

* 执行 closeResources 时解除对它的引用，即置为 ``null``

## <span id="states"><span id="streamOpen"> 状态 { #states }

`DiskBlockObjectWriter` 可以处于以下状态之一，这些状态与底层输出流的状态一致：

* 已初始化
* 已打开
* 已关闭

## <span id="write"> 写出记录 { #writing-out-record }

```scala
write(
  key: Any,
  value: Any): Unit
```

如果底层流尚未[打开](#streamOpen)，`write` 会[打开它](#open)。

`write` 请求 [SerializationStream](#objOut) 先[写出键](../serializer/SerializationStream.md#writeKey)，再写出[值](../serializer/SerializationStream.md#writeValue)。

最后，`write` [更新写入指标](#recordWritten)。

---

以下情况会使用 `write`：

* 请求 `BypassMergeSortShuffleWriter` [写出某个分区的记录](../shuffle/BypassMergeSortShuffleWriter.md#write)时

* 调用 `ExternalAppendOnlyMap` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalAppendOnlyMap.md#spillMemoryIteratorToDisk) 时

* 请求 `ExternalSorter` [把所有记录写入分区文件](../shuffle/ExternalSorter.md)时
    * 调用 `SpillableIterator` 的 `spill` 时

* 从 `WritablePartitionedPairCollection` 获取 `destructiveSortedWritablePartitionedIterator` 时

## <span id="commitAndGet"> commitAndGet { #commitandget }

```scala
commitAndGet(): FileSegment
```

如果 [streamOpen](#streamOpen) 已启用，`commitAndGet`……FIXME

否则，`commitAndGet` 返回一个新的 `FileSegment`，其对应的文件为 [File](#file)，起始位置为 committedPosition，长度为 `0`。

---

以下情况会使用 `commitAndGet`：

* 调用 `BypassMergeSortShuffleWriter` 的 [write](../shuffle/BypassMergeSortShuffleWriter.md#write) 时
* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时
* 调用 `DiskBlockObjectWriter` 的 [close](#close) 时
* 调用 `ExternalAppendOnlyMap` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalAppendOnlyMap.md#spillMemoryIteratorToDisk) 时
* 调用 `ExternalSorter` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalSorter.md#spillMemoryIteratorToDisk)、[writePartitionedFile](../shuffle/ExternalSorter.md) 时
* 调用 `UnsafeSorterSpillWriter` 的 [close](../memory/UnsafeSorterSpillWriter.md) 时

## <span id="close"> 提交写入并关闭资源 { #committing-writes-and-closing-resources }

```scala
close(): Unit
```

只有在已初始化时，`close` 才会先执行 [commitAndGet](#commitAndGet)，再执行 closeResources。否则，`close` 不做任何操作。

---

以下情况会使用 `close`：

* FIXME

## <span id="revertPartialWritesAndClose"> revertPartialWritesAndClose { #revertpartialwritesandclose }

```scala
revertPartialWritesAndClose(): File
```

`revertPartialWritesAndClose`……FIXME

以下情况会使用 `revertPartialWritesAndClose`：

* 调用 `ExternalSorter` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalSorter.md#spillMemoryIteratorToDisk) 时（遍历结束，且没有尚未提交的记录）
* 调用 `ExternalAppendOnlyMap` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalAppendOnlyMap.md#spillMemoryIteratorToDisk) 时（遍历结束，且没有尚未提交的记录）

## <span id="write-bytes"> 写出字节（从字节数组的指定偏移量开始） { #writing-bytes-from-byte-array-starting-from-offset }

```scala
write(
  kvBytes: Array[Byte],
  offs: Int,
  len: Int): Unit
```

`write`……FIXME

以下情况会使用 `write`：

* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时
* 创建 [UnsafeSorterSpillWriter](../memory/UnsafeSorterSpillWriter.md) 时（写入记录总数）
* `UnsafeSorterSpillWriter` [写入记录](../memory/UnsafeSorterSpillWriter.md#write)时

## <span id="open"> 打开 DiskBlockObjectWriter { #opening-diskblockobjectwriter }

```scala
open(): DiskBlockObjectWriter
```

`open` 打开 `DiskBlockObjectWriter`，即[初始化](#initialize)它，并重新设置内部输出流 [bs](#bs) 和 [objOut](#objOut)。

在内部，`open` 检查 `DiskBlockObjectWriter` 是否已关闭，即检查 hasBeenClosed 标志是否为假。如果已经关闭，`open` 会抛出 `IllegalStateException`：

```text
Writer already closed. Cannot be reopened.
```

如果 `DiskBlockObjectWriter` 尚未初始化，即 initialized 标志未启用，`open` 会[初始化](#initialize)它，并开启 initialized 标志。

无论 `DiskBlockObjectWriter` 是否已经初始化，`open` 都会针对 [blockId](#blockId) [请求 `SerializerManager` 包装输出流 `mcs` 以进行加密和压缩](../serializer/SerializerManager.md)，并将结果设为 [bs](#bs)。

`open` 请求 [SerializerInstance](#serializerInstance) [基于输出流 `bs` 创建序列化流](../serializer/SerializerInstance.md#serializeStream)，并将其设为 [objOut](#objOut)。

!!! note
    `open` 使用的是创建 `DiskBlockObjectWriter` 时传入的 [SerializerInstance](#serializerInstance)。

最后，`open` 开启 [streamOpen](#streamOpen) 标志。

当 `DiskBlockObjectWriter` [写出记录](#write)或[写出指定字节数组中的字节](#write-bytes)，且[流尚未打开](#streamOpen)时，会使用 `open`。

### <span id="initialize"> 初始化 { #initialization }

```scala
initialize(): Unit
```

`initialize` 创建一个用于写入[文件](#file)的 FileOutputStream，并启用追加模式（`append`），并取得与该文件输出流关联的 FileChannel。

`initialize` 用 [ShuffleWriteMetricsReporter](#writeMetrics) 和 FileOutputStream 创建一个 TimeTrackingOutputStream。

如果启用了 [checksumEnabled](#checksumEnabled)，`initialize`……FIXME

最后，`initialize` 创建一个 [BufferedOutputStream](#mcs)。

## <span id="checksumEnabled"> checksumEnabled 标志 { #checksumenabled-flag }

`DiskBlockObjectWriter` 定义了 `checksumEnabled` 标志，用于控制写入时是否计算数据的校验和

`checksumEnabled` 默认为 `false`，可以通过 [setChecksum](#setChecksum) 启用。

### <span id="setChecksum"> setChecksum { #setchecksum }

```scala
setChecksum(
  checksum: Checksum): Unit
```

`setChecksum`……FIXME

---

以下情况会使用 `setChecksum`：

* 在启用 spark.shuffle.checksum.enabled 的情况下，请求 `BypassMergeSortShuffleWriter` [写出记录](../shuffle/BypassMergeSortShuffleWriter.md#write)时
* 在启用 spark.shuffle.checksum.enabled 的情况下，调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时

## <span id="recordWritten"> 记录写入的字节数 { #recording-bytes-written }

```scala
recordWritten(): Unit
```

`recordWritten` 增大计数器 numRecordsWritten 的值。

`recordWritten` 调用 [ShuffleWriteMetricsReporter](#writeMetrics) 的 [incRecordsWritten](../shuffle/ShuffleWriteMetricsReporter.md#incRecordsWritten)。

根据计数器 numRecordsWritten，`recordWritten` 每写入 `16384` 字节就[更新一次写入字节数指标](#updateBytesWritten)。

---

以下情况会使用 `recordWritten`：

* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时
* 调用 `DiskBlockObjectWriter` 的 [write](#write) 时
* 调用 `UnsafeSorterSpillWriter` 的 [write](../memory/UnsafeSorterSpillWriter.md) 时

### <span id="updateBytesWritten"> 更新写入字节数指标 { #updating-bytes-written-metric }

```scala
updateBytesWritten(): Unit
```

`updateBytesWritten` 从 FileChannel 获取文件位置，即从文件开头到当前位置的字节数。然后，`updateBytesWritten` 根据当前文件位置和计数器 reportedPosition 的值，调用 [ShuffleWriteMetricsReporter](#writeMetrics) 的 [incBytesWritten](../shuffle/ShuffleWriteMetricsReporter.md#incBytesWritten)。

最后，`updateBytesWritten` 把计数器 reportedPosition 更新为当前文件位置，以便通过 [incBytesWritten](../shuffle/ShuffleWriteMetricsReporter.md#incBytesWritten) 正确报告写入的字节数。

## <span id="mcs"> BufferedOutputStream { #bufferedoutputstream }

```scala
mcs: ManualCloseOutputStream
```

调用 `DiskBlockObjectWriter` 的 [initialize](#initialize) 时，它会创建一个自定义的 `BufferedOutputStream`（[Java]({{ java.api }}/java/io/BufferedOutputStream.html)）。

在 closeResources 中，会关闭该 `BufferedOutputStream` 并解除对它的引用。

调用 [open](#open) 时，会用该 `BufferedOutputStream` 创建 [OutputStream](#bs)。

## <span id="bs"> OutputStream { #outputstream }

```scala
bs: OutputStream
```

调用 [open](#open) 时，`DiskBlockObjectWriter` 会[创建一个 OutputStream](../serializer/SerializerManager.md)。根据相应的配置，可以对该 `OutputStream` 进行加密和压缩。

在 closeResources 中，会关闭该 `OutputStream` 并解除对它的引用。

调用 [open](#open) 时，会用该 `OutputStream` 创建 [SerializationStream](#objOut)。

会请求该 `OutputStream` 执行以下操作：

* 在 [write](#write) 中写出字节
* 在 flush（以及 [commitAndGet](#commitAndGet)）中刷新
