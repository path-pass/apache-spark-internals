# 转换操作：RDD 上的惰性操作（创建一个或多个 RDD） { #transformations-lazy-operations-on-rdd-to-create-one-or-more-rdds }

**转换操作** 是 [RDD](RDD.md) 上的惰性操作，会创建一个或多个新的 RDD。

```scala
// T and U are Scala types
transformation: RDD[T] => RDD[U]
transformation: RDD[T] => Seq[RDD[U]]
```

换句话说，转换操作是以一个 RDD 为输入、以一个或多个 RDD 为输出的 *函数*。转换操作不会改变输入 RDD（因为 [RDD 不可变](index.md)，所以无法修改），而是通过应用它们所代表的计算生成一个或多个新的 RDD。

<span id="methods"></span>

**RDD 转换操作（公共 API，部分）**

<table markdown="1">
<tr markdown="1">
<th markdown="span">方法</th>
<th markdown="span">描述</th>
</tr>
<tr markdown="1">
<td markdown="block">

aggregate

</td>
<td markdown="block">

<span id="aggregate"></span>

```scala
aggregate[U](zeroValue: U)(
  seqOp:  (U, T) => U,
  combOp: (U, U) => U): U
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

barrier

</td>
<td markdown="block">

<span id="barrier"></span>

```scala
barrier(): RDDBarrier[T]
```

（*2.4.0 新增*）在[屏障执行模式](../barrier-execution-mode/index.md)中把当前阶段标记为[屏障阶段](../barrier-execution-mode/index.md#barrier-stage)，此时 Spark 必须同时启动所有任务

在内部，`barrier` 基于该 RDD 创建一个 [RDDBarrier](../barrier-execution-mode/RDDBarrier.md)

</td>
</tr>
<tr markdown="1">
<td markdown="block">

cache

</td>
<td markdown="block">

<span id="cache"></span>

```scala
cache(): this.type
```

以存储级别 [MEMORY_ONLY](../storage/StorageLevel.md) 持久化该 RDD

[persist](#persist) 的同义方法

</td>
</tr>
<tr markdown="1">
<td markdown="block">

coalesce

</td>
<td markdown="block">

<span id="coalesce"></span>

```scala
coalesce(
  numPartitions: Int,
  shuffle: Boolean = false,
  partitionCoalescer: Option[PartitionCoalescer] = Option.empty)
  (implicit ord: Ordering[T] = null): RDD[T]
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

filter

</td>
<td markdown="block">

<span id="filter"></span>

```scala
filter(f: T => Boolean): RDD[T]
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

flatMap

</td>
<td markdown="block">

<span id="flatMap"></span>

```scala
flatMap[U](f: T => TraversableOnce[U]): RDD[U]
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

map

</td>
<td markdown="block">

<span id="map"></span>

```scala
map[U](f: T => U): RDD[U]
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

mapPartitions

</td>
<td markdown="block">

<span id="mapPartitions"></span>

```scala
mapPartitions[U](
  f: Iterator[T] => Iterator[U],
  preservesPartitioning: Boolean = false): RDD[U]
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

mapPartitionsWithIndex

</td>
<td markdown="block">

<span id="mapPartitionsWithIndex"></span>

```scala
mapPartitionsWithIndex[U](
  f: (Int, Iterator[T]) => Iterator[U],
  preservesPartitioning: Boolean = false): RDD[U]
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

randomSplit

</td>
<td markdown="block">

<span id="randomSplit"></span>

```scala
randomSplit(
  weights: Array[Double],
  seed: Long = Utils.random.nextLong): Array[RDD[T]]
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

union

</td>
<td markdown="block">

<span id="union"></span>

```scala
++(other: RDD[T]): RDD[T]
union(other: RDD[T]): RDD[T]
```

</td>
</tr>
<tr markdown="1">
<td markdown="block">

persist

</td>
<td markdown="block">

<span id="persist"></span>

```scala
persist(): this.type
persist(newLevel: StorageLevel): this.type
```

</td>
</tr>
</table>

通过应用转换操作，你会逐步构建出 [RDD 血缘关系](lineage.md)，其中包含最终 RDD 的所有父 RDD。

转换操作是惰性的，也就是说不会立即执行。只有调用行动操作后，转换操作才会执行。

执行转换操作后，结果 RDD 总是与其父 RDD 不同，可能更小（例如 `filter`、`count`、`distinct`、`sample`）、更大（例如 `flatMap`、`union`、`cartesian`）或大小相同（例如 `map`）。

!!! caution

    有些转换操作可能会触发作业，例如 `sortBy`、[zipWithIndex](#zipWithIndex) 等。

**从 SparkContext 经转换操作得到结果**

![](../images/diagrams/rdd-sparkcontext-transformations-action.png)

某些转换操作可以 *流水线化*，这是 Spark 用来提高计算性能的一种优化。

```scala
scala> val file = sc.textFile("README.md")
file: org.apache.spark.rdd.RDD[String] = MapPartitionsRDD[54] at textFile at <console>:24

scala> val allWords = file.flatMap(_.split("\\W+"))
allWords: org.apache.spark.rdd.RDD[String] = MapPartitionsRDD[55] at flatMap at <console>:26

scala> val words = allWords.filter(!_.isEmpty)
words: org.apache.spark.rdd.RDD[String] = MapPartitionsRDD[56] at filter at <console>:28

scala> val pairs = words.map((_,1))
pairs: org.apache.spark.rdd.RDD[(String, Int)] = MapPartitionsRDD[57] at map at <console>:30

scala> val reducedByKey = pairs.reduceByKey(_ + _)
reducedByKey: org.apache.spark.rdd.RDD[(String, Int)] = ShuffledRDD[59] at reduceByKey at <console>:32

scala> val top10words = reducedByKey.takeOrdered(10)(Ordering[Int].reverse.on(_._2))
INFO SparkContext: Starting job: takeOrdered at <console>:34
...
INFO DAGScheduler: Job 18 finished: takeOrdered at <console>:34, took 0.074386 s
top10words: Array[(String, Int)] = Array((the,21), (to,14), (Spark,13), (for,11), (and,10), (##,8), (a,8), (run,7), (can,6), (is,6))
```

转换操作分为两类：

* [窄转换](#narrow-transformations)
* [宽转换](#wide-transformations)

## 窄转换 { #narrow-transformations }

*窄转换* 是 `map`、`filter` 等操作产生的结果，每个输出分区的计算只需要一个输入分区的数据，因此可以独立完成。

输出 RDD 的每个分区中的记录都来自父 RDD 的单个分区，计算结果时只需用到其中一部分分区。

Spark 把窄转换归并为一个阶段，这称为 *流水线化*。

## 宽转换 { #wide-transformations }

*宽转换* 是 `groupByKey` 和 `reduceByKey` 的结果。计算单个分区中的记录所需的数据可能分布在父 RDD 的多个分区中。

!!! note

    宽转换也称为 shuffle 转换，因为它们可能依赖 shuffle，也可能不依赖。

键相同的所有元组最终必须进入同一个分区，由同一个任务处理。为完成这些操作，Spark 必须执行一次 RDD shuffle，在集群各节点之间传输数据，并生成一个包含一组新分区的新阶段。

## <span id="zipWithIndex"> zipWithIndex { #zipwithindex }

```scala
zipWithIndex(): RDD[(T, Long)]
```

`zipWithIndex` 将这个 `RDD[T]` 中的每个元素与其对应的索引配对。

!!! caution

    如果源 RDD 的分区数大于 1，它会额外提交一个作业来计算起始索引。

    ```scala
    val onePartition = sc.parallelize(0 to 9, 1)

    scala> onePartition.partitions.length
    res0: Int = 1

    // no job submitted
    onePartition.zipWithIndex

    val eightPartitions = sc.parallelize(0 to 9, 8)

    scala> eightPartitions.partitions.length
    res1: Int = 8

    // submits a job
    eightPartitions.zipWithIndex
    ```

    **转换操作 zipWithIndex 提交的 Spark 作业**

    ![](../images/spark-transformations-zipWithIndex-webui.png)
