# 行动操作 { #actions }

**RDD 行动操作** 是生成具体的非 RDD 值的 [RDD 操作](spark-rdd-operations.md)。它们在 Spark 程序中把值物化出来。换句话说，返回值类型不是 `RDD[T]` 的 RDD 操作就是行动操作。

```text
action: RDD => a value
```

!!! note

    行动操作是同步的。可以使用 [AsyncRDDActions](#AsyncRDDActions)，在调用行动操作时释放调用线程。

行动操作会触发 [RDD 转换操作](index.md#transformations)的执行以返回值。简单地说，行动操作会对 [RDD 血缘图](lineage.md)求值。

可以把行动操作看作阀门：在行动操作触发之前，待处理的数据甚至还没有进入管道（即转换操作）。只有行动操作才能用实际数据将整个处理管道物化。

* `aggregate`
* `collect`
* `count`
* `countApprox*`
* `countByValue*`
* `first`
* `fold`
* `foreach`
* `foreachPartition`
* `max`
* `min`
* `reduce`
* `saveAs*`（例如 `saveAsTextFile`、`saveAsHadoopFile`）
* `take`
* `takeOrdered`
* `takeSample`
* `toLocalIterator`
* `top`
* `treeAggregate`
* `treeReduce`

行动操作通过 [SparkContext.runJob](../SparkContext.md#runJob) 或直接通过 [DAGScheduler.runJob](../scheduler/DAGScheduler.md#runJob) 运行[作业](../scheduler/ActiveJob.md)。

```text
scala> :type words

scala> words.count  // <1>
res0: Long = 502
```

!!! tip

    如果要在同一个 RDD 上执行两个或更多行动操作，应当缓存该 RDD 以获得更好的性能。参见 [RDD 缓存与持久化](spark-rdd-caching.md)。

调用行动操作之前，Spark 会使用 `SparkContext.clean` 清理闭包或函数，以便将其序列化并通过网络发送给 executor。如果无法清理用于计算的闭包或函数，清理过程可能会抛出 `SparkException`。

!!! note

    Spark 使用 `ClosureCleaner` 清理闭包。

## AsyncRDDActions { #AsyncRDDActions }

类 `AsyncRDDActions` 提供可在 RDD 上使用的异步行动操作（得益于 RDD 类中的隐式转换 `rddToAsyncRDDActions`）。这些方法返回一个 FutureAction。

可以使用以下异步方法：

* `countAsync`
* `collectAsync`
* `takeAsync`
* `foreachAsync`
* `foreachPartitionAsync`
