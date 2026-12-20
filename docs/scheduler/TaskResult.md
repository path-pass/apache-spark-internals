# TaskResult { #taskresult }

`TaskResult` 是类型为 `T` 的任务结果的抽象。

使用哪种 `TaskResult` 类型，是在 `TaskRunner` [运行完任务](../executor/TaskRunner.md#run-serializedResult)时决定的。

??? note "密封特质"
    `TaskResult` 是 Scala 中的 **密封特质**，这意味着它的所有实现都在同一个编译单元，即同一个文件中。

## <span id="DirectTaskResult"> DirectTaskResult { #directtaskresult }

`DirectTaskResult` 是一种 `TaskResult`，它会被序列化，并连同以下内容一起通过网络发送给 driver：

* <span id="valueBytes"> 结果值的字节序列（[java.nio.ByteBuffer]({{ java.api }}/java/nio/ByteBuffer.html)）
* <span id="accumUpdates"> [累加器](../accumulators/AccumulatorV2.md)更新
* <span id="metricPeaks"> 指标峰值

当任务结果的大小既小于 [spark.driver.maxResultSize](../configuration-properties.md#spark.driver.maxResultSize)，也小于[直接结果的大小上限](../executor/Executor.md#maxDirectResultSize)时，使用 `DirectTaskResult`。

## <span id="IndirectTaskResult"> IndirectTaskResult { #indirecttaskresult }

`IndirectTaskResult` 是指向 [BlockManager](../storage/BlockManager.md) 中某个任务结果的“指针”，包含：

* <span id="IndirectTaskResult-blockId"> [BlockId](../storage/BlockId.md)
* <span id="IndirectTaskResult-size"> 大小

`IndirectTaskResult` 实现了 [java.io.Serializable]({{ java.api }}/java/io/Serializable.html) 接口。

## <span id="Externalizable"> Externalizable { #externalizable }

`DirectTaskResult` 实现了 `Externalizable` 接口（[Java]({{ java.api }}/java/io/Externalizable.html)）。
