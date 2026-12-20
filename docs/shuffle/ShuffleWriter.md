# ShuffleWriter { #shufflewriter }

`ShuffleWriter[K, V]`（键类型为 `K`，值类型为 `V`）是对 [shuffle 写入器](#implementations)的[抽象](#contract)，这些写入器可以[把某个 RDD 分区的键值记录写入](#write) shuffle 系统。

调用 [ShuffleMapTask](../scheduler/ShuffleMapTask.md) 的 [run](../scheduler/ShuffleMapTask.md#runTask) 时会使用 `ShuffleWriter`，此时 `ShuffleMapTask` 借助 `ShuffleWriteProcessor` [把分区记录写入 shuffle 系统](ShuffleWriteProcessor.md#write)。

## 契约 { #contract }

### <span id="write"> 把分区记录写入 Shuffle 系统 { #writing-out-partition-records-to-shuffle-system }

```scala
write(
  records: Iterator[Product2[K, V]]): Unit
```

把某个分区的键值记录写入 shuffle 系统

以下情况会使用：

* 调用 `ShuffleWriteProcessor` 的 [write](ShuffleWriteProcessor.md#write) 时

### <span id="stop"> 停止 ShuffleWriter { #stopping-shufflewriter }

```scala
stop(
  success: Boolean): Option[MapStatus]
```

停止（_关闭_）`ShuffleWriter`，如果写入成功完成，则返回一个 [MapStatus](../scheduler/MapStatus.md)。`success` 标志表示任务执行的状态。

以下情况会使用：

* 调用 `ShuffleWriteProcessor` 的 [write](ShuffleWriteProcessor.md#write) 时

## 实现 { #implementations }

* [BypassMergeSortShuffleWriter](BypassMergeSortShuffleWriter.md)
* [SortShuffleWriter](SortShuffleWriter.md)
* [UnsafeShuffleWriter](UnsafeShuffleWriter.md)
