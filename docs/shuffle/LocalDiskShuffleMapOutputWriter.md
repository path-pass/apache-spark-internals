# LocalDiskShuffleMapOutputWriter { #localdiskshufflemapoutputwriter }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`LocalDiskShuffleMapOutputWriter` 是一种 [ShuffleMapOutputWriter](ShuffleMapOutputWriter.md)，它把 map 任务的 shuffle 输出写入本地磁盘上的数据文件和索引文件。

## 创建实例 { #creating-instance }

创建 `LocalDiskShuffleMapOutputWriter` 需要以下参数：

* <span id="shuffleId"> shuffle ID
* <span id="mapId"> map ID
* <span id="numPartitions"> 分区数
* <span id="blockResolver"> [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)
* <span id="sparkConf"> [SparkConf](../SparkConf.md)

调用 [LocalDiskShuffleExecutorComponents](LocalDiskShuffleExecutorComponents.md) 的 `createMapOutputWriter` 时，会创建 `LocalDiskShuffleMapOutputWriter`。

写入缓冲区的大小由配置属性 `spark.shuffle.localDisk.file.output.buffer` 指定；未设置时，沿用 [spark.shuffle.unsafe.file.output.buffer](../configuration-properties.md)。

## getPartitionWriter { #getPartitionWriter }

```java
ShufflePartitionWriter getPartitionWriter(
  int reducePartitionId) throws IOException
```

`getPartitionWriter` 是 [ShuffleMapOutputWriter](ShuffleMapOutputWriter.md#getPartitionWriter) 抽象的一部分。

`getPartitionWriter` 为给定的分区创建一个 `LocalDiskShufflePartitionWriter`。必须按分区 ID 递增的顺序调用，否则抛出 `IllegalArgumentException`。

第一次调用时，`getPartitionWriter` 会确定临时文件的路径（通常在首次写入时才创建文件）。所有分区依次写入这同一个临时文件。

分区写入器支持输出流和 NIO 通道两种写入方式，但同一个 `LocalDiskShuffleMapOutputWriter` 不应混用两者。

## commitAllPartitions { #commitAllPartitions }

```java
MapOutputCommitMessage commitAllPartitions(
  long[] checksums) throws IOException
```

`commitAllPartitions` 是 [ShuffleMapOutputWriter](ShuffleMapOutputWriter.md#commitAllPartitions) 抽象的一部分。

`commitAllPartitions` 执行以下操作：

1. 如果使用了 NIO 通道，检查通道位置是否等于已写入的字节数；不相等时抛出 `IOException`（用于发现 Linux 内核 2.6.32 中与 `transferTo` 有关的问题）
2. 关闭打开的流和通道
3. 请求 [IndexShuffleBlockResolver](#blockResolver) 提交 map 输出（`writeMetadataFileAndCommit`）：如果其他任务尝试已成功提交，就沿用已有的输出，并删除临时文件；否则写入索引文件，把临时文件重命名为数据文件，并在启用校验和时写入校验和文件
4. 返回包含各分区长度的 `MapOutputCommitMessage`

## abort { #abort }

```java
void abort(
  Throwable error) throws IOException
```

`abort` 是 [ShuffleMapOutputWriter](ShuffleMapOutputWriter.md#abort) 抽象的一部分。

`abort` 关闭打开的流和通道，并删除临时文件。删除失败时只记录一条 WARN 日志。
