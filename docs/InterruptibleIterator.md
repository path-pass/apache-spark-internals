# InterruptibleIterator：支持任务取消的迭代器 { #InterruptibleIterator }

`InterruptibleIterator` 是一种支持任务取消的自定义 Scala [Iterator](https://www.scala-lang.org/api/2.11.x/index.html#scala.collection.Iterator)，即[任务被中断（取消）时停止迭代](#hasNext)。

引用 Scala [Iterator](https://www.scala-lang.org/api/2.11.x/index.html#scala.collection.Iterator) 的官方文档：

> *Iterators* are data structures that allow to iterate over a sequence of elements. They have a `hasNext` method for checking if there is a next element available, and a `next` method which returns the next element and discards it from the iterator.
>
> （迭代器是可以遍历元素序列的数据结构。它有一个 `hasNext` 方法，用于检查是否还有下一个元素；还有一个 `next` 方法，返回下一个元素并将其从迭代器中丢弃。）

以下情况会[创建](#creating-instance) `InterruptibleIterator`：

* 请求 `RDD` [获取或计算 RDD 分区](rdd/RDD.md#getOrCompute)时

* 调用 [CoGroupedRDD](rdd/CoGroupedRDD.md#compute)、[HadoopRDD](rdd/HadoopRDD.md)、[NewHadoopRDD](rdd/NewHadoopRDD.md)、[ParallelCollectionRDD](rdd/ParallelCollectionRDD.md) 的 `compute` 计算分区时

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的键值记录](shuffle/BlockStoreShuffleReader.md#read)时

* 调用 `PairRDDFunctions` 的 [combineByKeyWithClassTag](rdd/PairRDDFunctions.md#combineByKeyWithClassTag) 时

* 调用 Spark SQL 的 `DataSourceRDD` 和 `JDBCRDD` 的 `compute` 计算分区时

* 调用 Spark SQL 的物理算子 `RangeExec` 的 `doExecute` 时

* 调用 PySpark 的 `BasePythonRunner` 的 `compute` 时

<span id="creating-instance"></span>
创建 `InterruptibleIterator` 需要以下参数：

* <span id="context"></span> [TaskContext](scheduler/TaskContext.md)
* <span id="delegate"></span> Scala `Iterator[T]`

!!! note

    `InterruptibleIterator` 是 Developer API，即面向 Spark 开发者的底层不稳定 API，可能会在 Apache Spark 的次要版本中变更或移除。

## `hasNext` 方法 { #hasNext }

```scala
hasNext: Boolean
```

!!! note

    `hasNext` 是 [Iterator 契约](https://www.scala-lang.org/api/2.11.x/index.html#scala.collection.Iterator@hasNext:Boolean)的一部分，用于测试该迭代器能否再提供一个元素。

`hasNext` 请求 [TaskContext](#context) [在任务被中断时杀死任务](scheduler/TaskContext.md#killTaskIfInterrupted)，即直接抛出 `TaskKilledException`，从而中断任务执行。

最后，`hasNext` 调用[被委托迭代器](#delegate)的 `hasNext`。

## `next` 方法 { #next }

```scala
next(): T
```

!!! note

    `next` 是 [Iterator 契约](https://www.scala-lang.org/api/2.11.x/index.html#scala.collection.Iterator@next():A)的一部分，用于生成该迭代器的下一个元素。

`next` 只是调用[被委托迭代器](#delegate)的 `next`。
