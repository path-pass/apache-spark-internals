# LocalDiskSingleSpillMapOutputWriter { #localdisksinglespillmapoutputwriter }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`LocalDiskSingleSpillMapOutputWriter` 是一种 [SingleSpillShuffleMapOutputWriter](SingleSpillShuffleMapOutputWriter.md)，它把唯一的溢写文件直接移动为本地磁盘上的 shuffle 数据文件。

## 创建实例 { #creating-instance }

创建 `LocalDiskSingleSpillMapOutputWriter` 需要以下参数：

* <span id="shuffleId"> shuffle ID
* <span id="mapId"> map ID
* <span id="blockResolver"> [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)

调用 [LocalDiskShuffleExecutorComponents](LocalDiskShuffleExecutorComponents.md) 的 `createSingleFileMapOutputWriter` 时，会创建 `LocalDiskSingleSpillMapOutputWriter`。

## transferMapSpillFile { #transferMapSpillFile }

```java
void transferMapSpillFile(
  File mapSpillFile,
  long[] partitionLengths,
  long[] checksums) throws IOException
```

`transferMapSpillFile` 是 [SingleSpillShuffleMapOutputWriter](SingleSpillShuffleMapOutputWriter.md#transferMapSpillFile) 抽象的一部分。

溢写文件的格式已经符合要求，并且包含所有分区的数据，因此不需要合并。`transferMapSpillFile` 执行以下操作：

1. 从 [IndexShuffleBlockResolver](#blockResolver) 获取数据文件的位置，并为它取一个临时文件名
2. 把溢写文件移动到该临时文件
3. 请求 [IndexShuffleBlockResolver](#blockResolver) 提交 map 输出（`writeMetadataFileAndCommit`）：如果其他任务尝试已成功提交，就沿用已有的输出，并删除临时文件；否则写入索引文件，把临时文件重命名为数据文件，并在启用校验和时写入校验和文件
