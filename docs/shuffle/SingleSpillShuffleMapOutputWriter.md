# SingleSpillShuffleMapOutputWriter { #singlespillshufflemapoutputwriter }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`SingleSpillShuffleMapOutputWriter` 是对 map 输出[写入器](#implementations)的[抽象](#contract)，针对只有一个溢写文件的情况做了优化：直接转移整个文件，不需要逐个分区重写。

这是一个可选的扩展。[ShuffleExecutorComponents](ShuffleExecutorComponents.md#createSingleFileMapOutputWriter) 默认不提供它。

## 契约 { #contract }

### transferMapSpillFile { #transferMapSpillFile }

```java
void transferMapSpillFile(
  File mapOutputFile,
  long[] partitionLengths,
  long[] checksums) throws IOException
```

转移包含该 map 任务所有分区数据的文件。

[UnsafeShuffleWriter](UnsafeShuffleWriter.md#mergeSpills) 合并溢写文件时，如果只有一个溢写文件，并且 `ShuffleExecutorComponents` 提供了 `SingleSpillShuffleMapOutputWriter`，就会使用 `transferMapSpillFile`；否则使用 [ShuffleMapOutputWriter](ShuffleMapOutputWriter.md)。

## 实现 { #implementations }

* [LocalDiskSingleSpillMapOutputWriter](LocalDiskSingleSpillMapOutputWriter.md)
