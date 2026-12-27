# ExternalAppendOnlyMap { #externalappendonlymap }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

`ExternalAppendOnlyMap` 是一种以 SizeTracker 为集合类型的 [Spillable](Spillable.md)。

`ExternalAppendOnlyMap[K, V, C]` 是一个参数化类型，其中 `K` 表示键的类型，`V` 表示值的类型，`C` 表示（部分）合并值的类型。

## 创建实例 { #creating-instance }

创建 ExternalAppendOnlyMap 需要以下参数：

* <span id="createCombiner"></span> createCombiner 函数（`V => C`）
* <span id="mergeValue"></span> mergeValue 函数（`(C, V) => C`）
* <span id="mergeCombiners"></span> mergeCombiners 函数（`(C, C) => C`）
* <span id="serializer"></span> 可选的 [Serializer](../serializer/Serializer.md)（默认：[系统 Serializer](../SparkEnv.md#serializer)）
* <span id="blockManager"></span> 可选的 [BlockManager](../storage/BlockManager.md)（默认：[系统 BlockManager](../SparkEnv.md#blockManager)）
* <span id="context"></span> [TaskContext](../scheduler/TaskContext.md)
* <span id="serializerManager"></span> 可选的 [SerializerManager](../serializer/SerializerManager.md)（默认：[系统 SerializerManager](../SparkEnv.md#serializerManager)）

以下情况会创建 ExternalAppendOnlyMap：

* 调用 Aggregator 的 [combineValuesByKey](../rdd/Aggregator.md#combineValuesByKey) 和 [combineCombinersByKey](../rdd/Aggregator.md#combineCombinersByKey) 时

* 请求 `CoGroupedRDD` [计算分区](../rdd/CoGroupedRDD.md)时

## SizeTrackingAppendOnlyMap { #currentMap }

ExternalAppendOnlyMap 管理一个 SizeTrackingAppendOnlyMap。

创建 ExternalAppendOnlyMap 时会立即创建一个 SizeTrackingAppendOnlyMap。此后，每当 [insertAll](#insertAll) 或 [forceSpill](#forceSpill) 将数据溢写到磁盘时，都会重新创建一个。

在 [forceSpill](#forceSpill) 和 [freeCurrentMap](#freeCurrentMap) 时，会解除对 SizeTrackingAppendOnlyMap 的引用（设为 ``null``），以便垃圾回收器回收其占用的内存。

[insertAll](#insertAll)、[spill](#spill)、[forceSpill](#forceSpill) 和 [iterator](#iterator) 会使用 SizeTrackingAppendOnlyMap。

## 从迭代器中插入所有键值对 { #insertAll }

```scala
insertAll(
  entries: Iterator[Product2[K, V]]): Unit
```

<span id="insertAll-update-function"></span>
insertAll 创建一个更新函数：对已有的值使用 [mergeValue](#mergeValue) 函数，对新值使用 [createCombiner](#createCombiner) 函数。

对输入迭代器中的每个键值对，insertAll 执行以下操作：

* 从 [SizeTrackingAppendOnlyMap](#currentMap) 获取估算大小，如果大于 _peakMemoryUsedBytes 指标，就更新该指标。

* [在必要时溢写到磁盘](Spillable.md#maybeSpill)，如果发生了溢写，就创建一个新的 [SizeTrackingAppendOnlyMap](#currentMap)

* 请求 [SizeTrackingAppendOnlyMap](#currentMap) 使用[更新](#insertAll-update-function)函数修改当前值

* [将已读元素计数器的值加一](Spillable.md)

### 用法 { #insertAll-usage }

以下情况会使用 insertAll：

* 调用 Aggregator 的 [combineValuesByKey](../rdd/Aggregator.md#combineValuesByKey) 和 [combineCombinersByKey](../rdd/Aggregator.md#combineCombinersByKey) 时

* 请求 `CoGroupedRDD` [计算分区](../rdd/CoGroupedRDD.md)时

* 请求 ExternalAppendOnlyMap 插入一个键值对时

### 前提条件 { #insertAll-requirements }

如果内部字段 [currentMap](#currentMap) 为 `null`，insertAll 会抛出 IllegalStateException：

```text
Cannot insert new elements into a map after calling iterator
```

## “合并后”键值对的迭代器 { #iterator }

```scala
iterator: Iterator[(K, C)]
```

iterator……FIXME

以下情况会使用 `iterator`：

* 使用 `Aggregator` 执行 [combineValuesByKey](../rdd/Aggregator.md#combineValuesByKey) 和 [combineCombinersByKey](../rdd/Aggregator.md#combineCombinersByKey) 时
* 计算 [CoGroupedRDD](../rdd/CoGroupedRDD.md) 的分区时
* 使用 `RDD.distinct` 算子，且可以在分区内直接去重时

## 在必要时溢写到磁盘 { #spill }

```scala
spill(
  collection: SizeTracker): Unit
```

spill……FIXME

以下情况会使用 `spill`：

* 插入元素之前，需要把已有的内存数据[溢写到磁盘](Spillable.md#maybeSpill)时
* [强制溢写到磁盘](#forceSpill)，且尚未开始读取数据时

## 强制溢写到磁盘 { #forceSpill }

```scala
forceSpill(): Boolean
```

如果确实发生了溢写，forceSpill 返回 `true`，否则返回 `false`。

forceSpill 根据当前状态执行不同的逻辑（更好的做法是采用能够识别当前状态的实现）。

如果正在使用 SpillableIterator，forceSpill 会请求它溢写；如果确实溢写了，就解除对 [SizeTrackingAppendOnlyMap](#currentMap) 的引用（设为 ``null``）。forceSpill 直接返回 SpillableIterator 溢写的结果。

如果 [SizeTrackingAppendOnlyMap](#currentMap) 中至少有一个元素，forceSpill 会把它[溢写](#spill)到磁盘，然后创建一个新的 [SizeTrackingAppendOnlyMap](#currentMap)，并总是返回 `true`。

其他情况下，forceSpill 直接返回 `false`。

forceSpill 是 [Spillable](Spillable.md) 抽象的一部分。

## 释放 SizeTrackingAppendOnlyMap 及其内存 { #freeCurrentMap }

```scala
freeCurrentMap(): Unit
```

如果 [SizeTrackingAppendOnlyMap](#currentMap) 仍然存在，freeCurrentMap 就会解除对它的引用（设为 ``null``），然后[释放全部内存](Spillable.md#releaseMemory)。

请求 SpillableIterator 销毁自身时会使用 freeCurrentMap。

## spillMemoryIteratorToDisk 方法 { #spillMemoryIteratorToDisk }

```scala
spillMemoryIteratorToDisk(
  inMemoryIterator: Iterator[(K, C)]): DiskMapIterator
```

spillMemoryIteratorToDisk……FIXME

以下情况会使用 `spillMemoryIteratorToDisk`：

* [溢写到磁盘](#spill)时
* 正在使用的 SpillableIterator 被要求溢写时
