# ShuffleMapOutputWriter { #shufflemapoutputwriter }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ShuffleMapOutputWriter` 是对 map 输出[写入器](#implementations)的[抽象](#contract)。它为每个 reduce 分区提供一个分区写入器，最后把所有写入作为一个原子操作提交。

[ShuffleExecutorComponents](ShuffleExecutorComponents.md#createMapOutputWriter) 负责创建 `ShuffleMapOutputWriter`。

## 契约 { #contract }

### getPartitionWriter { #getPartitionWriter }

```java
ShufflePartitionWriter getPartitionWriter(
  int reducePartitionId) throws IOException
```

返回给定 reduce 分区的写入器。

各次调用的 `reducePartitionId` 严格递增，同一分区不会调用两次。不保证每个分区都会调用，例如空分区可能被跳过。

以下情况会使用：

* [BypassMergeSortShuffleWriter](BypassMergeSortShuffleWriter.md) 把各分区的文件合并为一个文件时
* [UnsafeShuffleWriter](UnsafeShuffleWriter.md) 合并溢写文件时
* [ExternalSorter](ExternalSorter.md) 写出各分区的记录时（用于 [SortShuffleWriter](SortShuffleWriter.md)）

### commitAllPartitions { #commitAllPartitions }

```java
MapOutputCommitMessage commitAllPartitions(
  long[] checksums) throws IOException
```

提交所有分区写入器写入的数据，使下游的 reduce 任务可以读取。`checksums` 是各分区的校验和；未启用 shuffle 校验和时为空；没有记录可写时，也可能为空。

返回的 `MapOutputCommitMessage` 包含每个分区写入的字节数，以及可选的元数据。

[BypassMergeSortShuffleWriter](BypassMergeSortShuffleWriter.md)、[UnsafeShuffleWriter](UnsafeShuffleWriter.md) 和 [SortShuffleWriter](SortShuffleWriter.md) 写完所有记录后使用。`UnsafeShuffleWriter` 只有一个溢写文件时，可能改用 [SingleSpillShuffleMapOutputWriter](SingleSpillShuffleMapOutputWriter.md)，此时不使用 `commitAllPartitions`。

### abort { #abort }

```java
void abort(
  Throwable error) throws IOException
```

中止所有分区写入器的写入，使已写入的数据失效。实现还可以关闭资源、清理临时状态。

[BypassMergeSortShuffleWriter](BypassMergeSortShuffleWriter.md) 在写入或提交过程中遇到异常时使用；[UnsafeShuffleWriter](UnsafeShuffleWriter.md) 在合并溢写文件遇到异常时使用（`mergeSpillsUsingStandardWriter`）。

## 实现 { #implementations }

* [LocalDiskShuffleMapOutputWriter](LocalDiskShuffleMapOutputWriter.md)
