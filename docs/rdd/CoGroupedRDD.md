# CoGroupedRDD { #cogroupedrdd }

`CoGroupedRDD[K]` 是一种 [RDD](RDD.md)，对[父 RDD](#rdds) 执行 cogroup。

```scala
RDD[(K, Array[Iterable[_]])]
```

对于父 RDD 中的每个键 `k`，生成的 RDD 都包含一个元组，该元组包含这个键对应的值列表。

## 创建实例 { #creating-instance }

创建 `CoGroupedRDD` 需要以下参数：

* <span id="rdds"> 键值对 [RDD](RDD.md)（`Seq[RDD[_ <: Product2[K, _]]]`）
* <span id="part"> [Partitioner](Partitioner.md)

以下情况会创建 `CoGroupedRDD`：

* 使用算子 [RDD.cogroup](PairRDDFunctions.md#cogroup) 时
