# MemoryConsumer { #memoryconsumer }

`MemoryConsumer` 是对 [TaskMemoryManager](TaskMemoryManager.md#consumers) 所管理的、支持[溢写](#spill)的[内存消费者](#implementations)的[抽象](#contract)。

`MemoryConsumer` 对应任务中的各个算子和数据结构。`TaskMemoryManager` 接收来自 `MemoryConsumer` 的内存分配请求，并在内存不足时回调这些消费者以触发[溢写](#spill)。

`MemoryConsumer` 的主要作用是跟踪[已分配的内存量](#used)。

## 契约 { #contract }

### <span id="spill"> 溢写 { #spilling }

```java
void spill() // (1)
long spill(
  long size,
  MemoryConsumer trigger)
```

1. 以 `MAX_VALUE` 作为大小，以当前 `MemoryConsumer` 作为溢写的触发者

以下情况会使用：

* 请求 `TaskMemoryManager` [获取执行内存](TaskMemoryManager.md#acquireExecutionMemory)，并执行 [trySpillAndAcquire](TaskMemoryManager.md#trySpillAndAcquire) 时
* 调用 `ShuffleExternalSorter` 的 [growPointerArrayIfNecessary](../shuffle/ShuffleExternalSorter.md#growPointerArrayIfNecessary) 和 [insertRecord](../shuffle/ShuffleExternalSorter.md#insertRecord) 时
* 调用 `UnsafeExternalSorter` 的 [createWithExistingInMemorySorter](UnsafeExternalSorter.md#createWithExistingInMemorySorter)、[growPointerArrayIfNecessary](UnsafeExternalSorter.md#growPointerArrayIfNecessary)、[insertRecord](UnsafeExternalSorter.md#insertRecord) 和 [merge](UnsafeExternalSorter.md#merge) 时

## 实现 { #implementations }

* [BytesToBytesMap](../BytesToBytesMap.md)
* [ShuffleExternalSorter](../shuffle/ShuffleExternalSorter.md)
* [Spillable](../shuffle/Spillable.md)
* [UnsafeExternalSorter](UnsafeExternalSorter.md)
* _其他一些实现_

## 创建实例 { #creating-instance }

创建 `MemoryConsumer` 需要以下参数：

* <span id="taskMemoryManager"> [TaskMemoryManager](TaskMemoryManager.md)
* <span id="pageSize"> 页大小
* <span id="mode"> `MemoryMode`（`ON_HEAP` 或 `OFF_HEAP`）

??? note "抽象类"
    `MemoryConsumer` 是抽象类，不能直接创建。创建 MemoryConsumer 的[具体实现](#implementations)时，会间接创建它。
