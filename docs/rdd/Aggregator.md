# Aggregator { #aggregator }

`Aggregator` 是一组<<aggregation-functions, 聚合函数>>，转换操作 rdd:PairRDDFunctions.md#combineByKeyWithClassTag[PairRDDFunctions.combineByKeyWithClassTag] 用它们来聚合数据。

`Aggregator[K, V, C]` 是一个参数化类型，其中 `K` 为键类型，`V` 为值类型，`C` 表示（部分）合并值的类型。

[[creating-instance]][[aggregation-functions]]
Aggregator 用以下函数把 `RDD[(K, V)]` 转换为 `RDD[(K, C)]`（C 为“合并类型”）：

* [[createCombiner]] `createCombiner: V => C`
* [[mergeValue]] `mergeValue: (C, V) => C`
* [[mergeCombiners]] `mergeCombiners: (C, C) => C`

创建 [ShuffleDependency](ShuffleDependency.md) 和 [ExternalSorter](../shuffle/ExternalSorter.md) 时会使用 Aggregator。

== [[combineValuesByKey]] 方法 combineValuesByKey

[source, scala]
----
combineValuesByKey(
  iter: Iterator[_ <: Product2[K, V]],
  context: TaskContext): Iterator[(K, C)]
----

combineValuesByKey 用<<aggregation-functions, 聚合函数>>创建一个新的 shuffle:ExternalAppendOnlyMap.md[ExternalAppendOnlyMap]。

combineValuesByKey 请求该 ExternalAppendOnlyMap shuffle:ExternalAppendOnlyMap.md#insertAll[插入]给定迭代器中的所有键值对（即一个分区的值）。

combineValuesByKey <<updateMetrics, 更新任务指标>>。

最后，combineValuesByKey 从该 ExternalAppendOnlyMap 获取一个 shuffle:ExternalAppendOnlyMap.md#iterator[“合并后”键值对的迭代器]。

以下情况会使用 combineValuesByKey：

* 使用转换操作 rdd:PairRDDFunctions.md#combineByKeyWithClassTag[PairRDDFunctions.combineByKeyWithClassTag] 时（传入的分区器与 RDD 的分区器相同）

* 请求 BlockStoreShuffleReader shuffle:BlockStoreShuffleReader.md#read[为 reduce 任务读取合并后的记录]时（[map 端部分聚合标志](ShuffleDependency.md#mapSideCombine)关闭）

== [[combineCombinersByKey]] 方法 combineCombinersByKey

[source, scala]
----
combineCombinersByKey(
  iter: Iterator[_ <: Product2[K, C]],
  context: TaskContext): Iterator[(K, C)]
----

combineCombinersByKey……FIXME

请求 BlockStoreShuffleReader shuffle:BlockStoreShuffleReader.md#read[为 reduce 任务读取合并后的记录]时（[map 端部分聚合标志](ShuffleDependency.md#mapSideCombine)打开），会使用 combineCombinersByKey。

== [[updateMetrics]] 更新任务指标

[source, scala]
----
updateMetrics(
  context: TaskContext,
  map: ExternalAppendOnlyMap[_, _, _]): Unit
----

updateMetrics 从输入的 [TaskContext](../scheduler/TaskContext.md) 获取 [TaskMetrics](../scheduler/TaskContext.md#taskMetrics)，并根据输入的 [ExternalAppendOnlyMap](../shuffle/ExternalAppendOnlyMap.md) 的指标更新以下指标：

* executor:TaskMetrics.md#incMemoryBytesSpilled[增加内存溢写字节数]

* executor:TaskMetrics.md#incDiskBytesSpilled[增加磁盘溢写字节数]

* executor:TaskMetrics.md#incPeakExecutionMemory[累加执行内存峰值]

调用 Aggregator 的 <<combineValuesByKey, combineValuesByKey>> 和 <<combineCombinersByKey, combineCombinersByKey>> 时，会使用 updateMetrics。
