---
tags:
  - DeveloperApi
---

# ShuffleWriteMetrics { #shufflewritemetrics }

`ShuffleWriteMetrics` 是一种 [ShuffleWriteMetricsReporter](../shuffle/ShuffleWriteMetricsReporter.md)，用于报告 shuffle map 任务中与写入 shuffle 数据相关的指标（[累加器](../accumulators/index.md)）：

* shuffle 写入字节数（Shuffle Bytes Written）
* shuffle 写入时间（Shuffle Write Time）
* shuffle 写入记录数（Shuffle Records Written）

## 创建实例 { #creating-instance }

创建 `ShuffleWriteMetrics` 不需要输入参数。

以下情况会创建 `ShuffleWriteMetrics`：

* [创建](TaskMetrics.md#shuffleWriteMetrics) `TaskMetrics` 时
* 调用 `ShuffleExternalSorter` 的 [writeSortedFile](../shuffle/ShuffleExternalSorter.md#writeSortedFile) 时
* 调用 [BytesToBytesMap](../BytesToBytesMap.md) 中 `MapIterator` 的 `spill` 时
* [创建](../shuffle/ExternalAppendOnlyMap.md#writeMetrics) `ExternalAppendOnlyMap` 时
* 调用 `ExternalSorter` 的 [spillMemoryIteratorToDisk](../shuffle/ExternalSorter.md#spillMemoryIteratorToDisk) 时
* 调用 `UnsafeExternalSorter` 的 [spill](../memory/UnsafeExternalSorter.md#spill) 时
* 调用 [UnsafeExternalSorter](../memory/UnsafeExternalSorter.md) 中 `SpillableIterator` 的 `spill` 时

## <span id="TaskMetrics"> TaskMetrics { #taskmetrics }

`ShuffleWriteMetrics` 可以通过 [TaskMetrics.shuffleWriteMetrics](TaskMetrics.md#shuffleWriteMetrics) 访问。

## <span id="Serializable"> Serializable { #serializable }

`ShuffleWriteMetrics` 实现了 `Serializable` 接口（[Java]({{ java.api }}/java/io/Serializable.html)）。
