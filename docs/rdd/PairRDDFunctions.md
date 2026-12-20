# PairRDDFunctions { #pairrddfunctions }

`PairRDDFunctions` 是 [RDD](RDD.md) API 的扩展，提供额外的高层算子来处理键值对 RDD（`RDD[(K, V)]`）。

通过 Scala 隐式转换，键值对 RDD 可以使用 `PairRDDFunctions`。

`PairRDDFunctions` 的核心是 [combineByKeyWithClassTag](#combineByKeyWithClassTag)。

## <span id="aggregateByKey"> aggregateByKey { #aggregatebykey }

```scala
aggregateByKey[U: ClassTag](
  zeroValue: U)(
  seqOp: (U, V) => U,
  combOp: (U, U) => U): RDD[(K, U)] // (1)!
aggregateByKey[U: ClassTag](
  zeroValue: U,
  numPartitions: Int)(seqOp: (U, V) => U,
  combOp: (U, U) => U): RDD[(K, U)] // (2)!
aggregateByKey[U: ClassTag](
  zeroValue: U,
  partitioner: Partitioner)(
  seqOp: (U, V) => U,
  combOp: (U, U) => U): RDD[(K, U)]
```

1. 使用[默认 Partitioner](Partitioner.md#defaultPartitioner)
2. 创建一个分区数为给定 `numPartitions` 的 [HashPartitioner](HashPartitioner.md)

`aggregateByKey`……FIXME

## <span id="combineByKey"> combineByKey { #combinebykey }

```scala
combineByKey[C](
  createCombiner: V => C,
  mergeValue: (C, V) => C,
  mergeCombiners: (C, C) => C): RDD[(K, C)]
combineByKey[C](
  createCombiner: V => C,
  mergeValue: (C, V) => C,
  mergeCombiners: (C, C) => C,
  numPartitions: Int): RDD[(K, C)]
combineByKey[C](
  createCombiner: V => C,
  mergeValue: (C, V) => C,
  mergeCombiners: (C, C) => C,
  partitioner: Partitioner,
  mapSideCombine: Boolean = true,
  serializer: Serializer = null): RDD[(K, C)]
```

1. 使用[默认 Partitioner](Partitioner.md#defaultPartitioner)
2. 创建一个分区数为给定 `numPartitions` 的 [HashPartitioner](HashPartitioner.md)

`combineByKey`……FIXME

## <span id="combineByKeyWithClassTag"> combineByKeyWithClassTag { #combinebykeywithclasstag }

```scala
combineByKeyWithClassTag[C](
  createCombiner: V => C,
  mergeValue: (C, V) => C,
  mergeCombiners: (C, C) => C)(implicit ct: ClassTag[C]): RDD[(K, C)] // (1)!
combineByKeyWithClassTag[C](
  createCombiner: V => C,
  mergeValue: (C, V) => C,
  mergeCombiners: (C, C) => C,
  numPartitions: Int)(implicit ct: ClassTag[C]): RDD[(K, C)] // (2)!
combineByKeyWithClassTag[C](
  createCombiner: V => C,
  mergeValue: (C, V) => C,
  mergeCombiners: (C, C) => C,
  partitioner: Partitioner,
  mapSideCombine: Boolean = true,
  serializer: Serializer = null)(implicit ct: ClassTag[C]): RDD[(K, C)]
```

1. 使用[默认 Partitioner](Partitioner.md#defaultPartitioner)
2. 使用一个分区数为给定 `numPartitions` 的 [HashPartitioner](HashPartitioner.md)

`combineByKeyWithClassTag` 为给定的聚合函数创建一个 [Aggregator](Aggregator.md)。

`combineByKeyWithClassTag` 根据给定的 [Partitioner](Partitioner.md) 走不同分支。

如果输入的分区器与 RDD 的分区器相同，`combineByKeyWithClassTag` 只需以如下参数在该 RDD 上调用 [mapPartitions](spark-rdd-transformations.md#mapPartitions)：

* [Aggregator](Aggregator.md#combineValuesByKey) 的迭代器

* 打开标志 `preservesPartitioning`

如果输入的分区器与 RDD 的分区器不同，`combineByKeyWithClassTag` 会用 `Serializer`、`Aggregator` 和标志 `mapSideCombine` 创建一个 [ShuffledRDD](ShuffledRDD.md)。

### <span id="combineByKeyWithClassTag-usage"> 用途 { #usage }

`combineByKeyWithClassTag` 是以下高层 RDD 键值对转换操作的基础：

* [aggregateByKey](#aggregateByKey)
* [combineByKey](#combineByKey)
* [countApproxDistinctByKey](#countApproxDistinctByKey)
* [foldByKey](#foldByKey)
* [groupByKey](#groupByKey)
* [reduceByKey](#reduceByKey)

### <span id="combineByKeyWithClassTag-requirements"> 要求 { #requirements }

`combineByKeyWithClassTag` 要求 `mergeCombiners` 已定义（不为 ``null``），否则抛出 `IllegalArgumentException`：

```text
mergeCombiners must be defined
```

如果键是数组类型，且打开了标志 `mapSideCombine`，`combineByKeyWithClassTag` 会抛出 `SparkException`：

```text
Cannot use map-side combining with array keys.
```

如果键是 `array` 类型，且分区器是 [HashPartitioner](HashPartitioner.md)，`combineByKeyWithClassTag` 会抛出 `SparkException`：

```text
HashPartitioner cannot partition array keys.
```

### <span id="combineByKeyWithClassTag-example"> 示例 { #example }

```text
val nums = sc.parallelize(0 to 9, numSlices = 4)
val groups = nums.keyBy(_ % 2)
def createCombiner(n: Int) = {
  println(s"createCombiner($n)")
  n
}
def mergeValue(n1: Int, n2: Int) = {
  println(s"mergeValue($n1, $n2)")
  n1 + n2
}
def mergeCombiners(c1: Int, c2: Int) = {
  println(s"mergeCombiners($c1, $c2)")
  c1 + c2
}
val countByGroup = groups.combineByKeyWithClassTag(
  createCombiner,
  mergeValue,
  mergeCombiners)
println(countByGroup.toDebugString)
/*
(4) ShuffledRDD[3] at combineByKeyWithClassTag at <console>:31 []
 +-(4) MapPartitionsRDD[1] at keyBy at <console>:25 []
    |  ParallelCollectionRDD[0] at parallelize at <console>:24 []
*/
```

## <span id="countApproxDistinctByKey"> countApproxDistinctByKey { #countapproxdistinctbykey }

```scala
countApproxDistinctByKey(
  relativeSD: Double = 0.05): RDD[(K, Long)] // (1)!
countApproxDistinctByKey(
  relativeSD: Double,
  numPartitions: Int): RDD[(K, Long)] // (2)!
countApproxDistinctByKey(
  relativeSD: Double,
  partitioner: Partitioner): RDD[(K, Long)]
countApproxDistinctByKey(
  p: Int,
  sp: Int,
  partitioner: Partitioner): RDD[(K, Long)]
```

1. 使用[默认 Partitioner](Partitioner.md#defaultPartitioner)
2. 创建一个分区数为给定 `numPartitions` 的 [HashPartitioner](HashPartitioner.md)

`countApproxDistinctByKey`……FIXME

## <span id="foldByKey"> foldByKey { #foldbykey }

```scala
foldByKey(
  zeroValue: V)(
  func: (V, V) => V): RDD[(K, V)] // (1)!
foldByKey(
  zeroValue: V,
  numPartitions: Int)(
  func: (V, V) => V): RDD[(K, V)] // (2)!
foldByKey(
  zeroValue: V,
  partitioner: Partitioner)(
  func: (V, V) => V): RDD[(K, V)]
```

1. 使用[默认 Partitioner](Partitioner.md#defaultPartitioner)
2. 创建一个分区数为给定 `numPartitions` 的 [HashPartitioner](HashPartitioner.md)

`foldByKey`……FIXME

---

以下情况会使用 `foldByKey`：

* 使用高层算子 [RDD.treeAggregate](RDD.md#treeAggregate) 时

## <span id="groupByKey"> groupByKey { #groupbykey }

```scala
groupByKey(): RDD[(K, Iterable[V])] // (1)!
groupByKey(
  numPartitions: Int): RDD[(K, Iterable[V])] // (2)!
groupByKey(
  partitioner: Partitioner): RDD[(K, Iterable[V])]
```

1. 使用[默认 Partitioner](Partitioner.md#defaultPartitioner)
2. 创建一个分区数为给定 `numPartitions` 的 [HashPartitioner](HashPartitioner.md)

`groupByKey`……FIXME

---

以下情况会使用 `groupByKey`：

* 使用高层算子 [RDD.groupBy](RDD.md#groupBy) 时

## <span id="partitionBy"> partitionBy { #partitionby }

```scala
partitionBy(
  partitioner: Partitioner): RDD[(K, V)]
```

`partitionBy`……FIXME

## <span id="reduceByKey"> reduceByKey { #reducebykey }

```scala
reduceByKey(
  func: (V, V) => V): RDD[(K, V)] // (1)!
reduceByKey(
  func: (V, V) => V,
  numPartitions: Int): RDD[(K, V)] // (2)!
reduceByKey(
  partitioner: Partitioner,
  func: (V, V) => V): RDD[(K, V)]
```

1. 使用[默认 Partitioner](Partitioner.md#defaultPartitioner)
2. 创建一个分区数为给定 `numPartitions` 的 [HashPartitioner](HashPartitioner.md)

`reduceByKey` 在某种程度上是 [aggregateByKey](#aggregateByKey) 的特例。

---

以下情况会使用 `reduceByKey`：

* 使用高层算子 [RDD.distinct](RDD.md#distinct) 时

## <span id="saveAsNewAPIHadoopFile"> saveAsNewAPIHadoopFile { #saveasnewapihadoopfile }

```scala
saveAsNewAPIHadoopFile(
  path: String,
  keyClass: Class[_],
  valueClass: Class[_],
  outputFormatClass: Class[_ <: NewOutputFormat[_, _]],
  conf: Configuration = self.context.hadoopConfiguration): Unit
saveAsNewAPIHadoopFile[F <: NewOutputFormat[K, V]](
  path: String)(implicit fm: ClassTag[F]): Unit
```

`saveAsNewAPIHadoopFile` 为给定的 `Configuration`（[Hadoop]({{ hadoop.api }}/org/apache/hadoop/conf/Configuration.html)）创建一个新的 `Job`（[Hadoop MapReduce]({{ hadoop.api }}/org/apache/hadoop/mapreduce/Job.html)）。

`saveAsNewAPIHadoopFile` 用给定的 `keyClass`、`valueClass` 和 `outputFormatClass` 配置该 `Job`。

`saveAsNewAPIHadoopFile` 把配置属性 `mapreduce.output.fileoutputformat.outputdir` 设为给定的 `path`，然后调用 [saveAsNewAPIHadoopDataset](#saveAsNewAPIHadoopDataset)。

## <span id="saveAsNewAPIHadoopDataset"> saveAsNewAPIHadoopDataset { #saveasnewapihadoopdataset }

```scala
saveAsNewAPIHadoopDataset(
  conf: Configuration): Unit
```

`saveAsNewAPIHadoopDataset` 用给定的 `Configuration` 创建一个新的 [HadoopMapReduceWriteConfigUtil](../HadoopMapReduceWriteConfigUtil.md)，并[写出该 RDD](../SparkHadoopWriter.md#write)。

应按照配置 Hadoop MapReduce 作业的方式，在 `Configuration` 中设置所有相关的输出参数（[输出格式]({{ hadoop.api }}/org/apache/hadoop/mapreduce/OutputFormat.html)、输出路径，例如要写入的表名）。
