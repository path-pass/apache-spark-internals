# OrderedRDDFunctions { #orderedrddfunctions }

```scala
class OrderedRDDFunctions[
  K: Ordering : ClassTag,
  V: ClassTag,
  P <: Product2[K, V] : ClassTag]
```

`OrderedRDDFunctions` 为键可排序的键值对 RDD（`RDD[(K, V)]`）提供额外的算子。只要作用域中存在隐式 `Ordering[K]`，键类型 `K` 就是可排序的。

!!! tip
    要进一步了解 [Ordering]({{ scala.api }}/scala/math/Ordering.html)，请参阅 [Scala 标准库]({{ scala.api }}/)文档。

## 创建实例 { #creating-instance }

创建 `OrderedRDDFunctions` 需要以下参数：

* <span id="self"> 元素类型为 `P` 的 [RDD](RDD.md)

`OrderedRDDFunctions` 通过隐式方法 [RDD.rddToOrderedRDDFunctions](RDD.md#rddToOrderedRDDFunctions) 创建。

## <span id="filterByRange"> filterByRange { #filterbyrange }

```scala
filterByRange(
  lower: K,
  upper: K): RDD[P]
```

`filterByRange`……FIXME

## <span id="repartitionAndSortWithinPartitions"> repartitionAndSortWithinPartitions { #repartitionandsortwithinpartitions }

```scala
repartitionAndSortWithinPartitions(
  partitioner: Partitioner): RDD[(K, V)]
```

`repartitionAndSortWithinPartitions` 用给定的 [Partitioner](Partitioner.md) 创建一个 [ShuffledRDD](ShuffledRDD.md)。

!!! note
    `repartitionAndSortWithinPartitions` 是算子 [sortByKey](#sortByKey) 的泛化。

## <span id="sortByKey"> sortByKey { #sortbykey }

```scala
sortByKey(
  ascending: Boolean = true,
  numPartitions: Int = self.partitions.length): RDD[(K, V)]
```

`sortByKey`（用 [RDD](#self) 和一个 [RangePartitioner](RangePartitioner.md)）创建一个 [ShuffledRDD](ShuffledRDD.md)。

!!! note
    `sortByKey` 是算子 [repartitionAndSortWithinPartitions](#repartitionAndSortWithinPartitions) 的特化。

以下情况会使用 `sortByKey`：

* 使用高层算子 [RDD.sortBy](RDD.md#sortBy) 时
