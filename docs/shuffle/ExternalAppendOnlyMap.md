# ExternalAppendOnlyMap { #externalappendonlymap }

`ExternalAppendOnlyMap` 是一种以 SizeTracker 为集合类型的 [Spillable](Spillable.md)。

`ExternalAppendOnlyMap[K, V, C]` 是一个参数化类型，其中 `K` 表示键的类型，`V` 表示值的类型，`C` 表示（部分）合并值的类型。

## 创建实例 { #creating-instance }

创建 ExternalAppendOnlyMap 需要以下参数：

* [[createCombiner]] createCombiner 函数（`V => C`）
* [[mergeValue]] mergeValue 函数（`(C, V) => C`）
* [[mergeCombiners]] mergeCombiners 函数（`(C, C) => C`）
* [[serializer]] 可选的 serializer:Serializer.md[Serializer]（默认：core:SparkEnv.md#serializer[系统 Serializer]）
* [[blockManager]] 可选的 storage:BlockManager.md[BlockManager]（默认：core:SparkEnv.md#blockManager[系统 BlockManager]）
* [[context]] [TaskContext](../scheduler/TaskContext.md)
* [[serializerManager]] 可选的 serializer:SerializerManager.md[SerializerManager]（默认：core:SparkEnv.md#serializerManager[系统 SerializerManager]）

以下情况会创建 ExternalAppendOnlyMap：

* 调用 Aggregator 的 rdd:Aggregator.md#combineValuesByKey[combineValuesByKey] 和 rdd:Aggregator.md#combineCombinersByKey[combineCombinersByKey] 时

* 请求 `CoGroupedRDD` [计算分区](../rdd/CoGroupedRDD.md#compute)时

== [[currentMap]] SizeTrackingAppendOnlyMap

ExternalAppendOnlyMap 管理一个 SizeTrackingAppendOnlyMap。

创建 ExternalAppendOnlyMap 时会立即创建一个 SizeTrackingAppendOnlyMap。此后，每当 <<insertAll, insertAll>> 或 <<forceSpill, forceSpill>> 将数据溢写到磁盘时，都会重新创建一个。

在 <<forceSpill, forceSpill>> 和 <<freeCurrentMap, freeCurrentMap>> 时，会解除对 SizeTrackingAppendOnlyMap 的引用（设为 ``null``），以便垃圾回收器回收其占用的内存。

<<insertAll, insertAll>>、<<spill, spill>>、<<forceSpill, forceSpill>> 和 <<iterator, iterator>> 会使用 SizeTrackingAppendOnlyMap。

== [[insertAll]] 从迭代器中插入所有键值对

[source, scala]
----
insertAll(
  entries: Iterator[Product2[K, V]]): Unit
----

[[insertAll-update-function]]
insertAll 创建一个更新函数：对已有的值使用 <<mergeValue, mergeValue>> 函数，对新值使用 <<createCombiner, createCombiner>> 函数。

对输入迭代器中的每个键值对，insertAll 执行以下操作：

* 从 <<currentMap, SizeTrackingAppendOnlyMap>> 获取估算大小，如果大于 <<_peakMemoryUsedBytes, _peakMemoryUsedBytes>> 指标，就更新该指标。

* shuffle:Spillable.md#maybeSpill[在必要时溢写到磁盘]，如果发生了溢写，就创建一个新的 <<currentMap, SizeTrackingAppendOnlyMap>>

* 请求 <<currentMap, SizeTrackingAppendOnlyMap>> 使用<<insertAll-update-function, 更新>>函数修改当前值

* shuffle:Spillable.md#addElementsRead[将已读元素计数器的值加一]

=== [[insertAll-usage]] 用法

以下情况会使用 insertAll：

* 调用 Aggregator 的 rdd:Aggregator.md#combineValuesByKey[combineValuesByKey] 和 rdd:Aggregator.md#combineCombinersByKey[combineCombinersByKey] 时

* 请求 `CoGroupedRDD` [计算分区](../rdd/CoGroupedRDD.md#compute)时

* 请求 ExternalAppendOnlyMap <<insert, 插入一个键值对>>时

=== [[insertAll-requirements]] 前提条件

如果内部字段 <<currentMap, currentMap>> 为 `null`，insertAll 会抛出 IllegalStateException：

[source,plaintext]
----
Cannot insert new elements into a map after calling iterator
----

== [[iterator]] “合并后”键值对的迭代器

[source, scala]
----
iterator: Iterator[(K, C)]
----

iterator……FIXME

iterator 用于……FIXME

== [[spill]] 在必要时溢写到磁盘

[source, scala]
----
spill(
  collection: SizeTracker): Unit
----

spill……FIXME

spill 用于……FIXME

== [[forceSpill]] 强制溢写到磁盘

[source, scala]
----
forceSpill(): Boolean
----

如果确实发生了溢写，forceSpill 返回 `true`，否则返回 `false`。

forceSpill 根据当前状态执行不同的逻辑（更好的做法是采用能够识别当前状态的实现）。

如果正在使用 <<readingIterator, SpillableIterator>>，forceSpill 会请求它溢写；如果确实溢写了，就解除对 <<currentMap, SizeTrackingAppendOnlyMap>> 的引用（设为 ``null``）。forceSpill 直接返回 <<readingIterator, SpillableIterator>> 溢写的结果。

如果 <<currentMap, SizeTrackingAppendOnlyMap>> 中至少有一个元素，forceSpill 会把它<<spill, 溢写>>到磁盘，然后创建一个新的 <<currentMap, SizeTrackingAppendOnlyMap>>，并总是返回 `true`。

其他情况下，forceSpill 直接返回 `false`。

forceSpill 是 shuffle:Spillable.md[Spillable] 抽象的一部分。

== [[freeCurrentMap]] 释放 SizeTrackingAppendOnlyMap 及其内存

[source, scala]
----
freeCurrentMap(): Unit
----

如果 <<currentMap, SizeTrackingAppendOnlyMap>> 仍然存在，freeCurrentMap 就会解除对它的引用（设为 ``null``），然后 shuffle:Spillable.md#releaseMemory[释放全部内存]。

请求 SpillableIterator 销毁自身时会使用 freeCurrentMap。

== [[spillMemoryIteratorToDisk]] spillMemoryIteratorToDisk 方法

[source, scala]
----
spillMemoryIteratorToDisk(
  inMemoryIterator: Iterator[(K, C)]): DiskMapIterator
----

spillMemoryIteratorToDisk……FIXME

spillMemoryIteratorToDisk 用于……FIXME
