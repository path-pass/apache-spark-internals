---
tags:
  - DeveloperApi
---

# Dependency { #dependency }

`Dependency[T]` 是 `RDD` 之间[依赖](#implementations)的[抽象](#contract)。

每当使用 `map`、`flatMap` 等 RDD 转换操作构建 [RDD 血缘图](lineage.md)时，`Dependency` 就是图中的边。

## 契约 { #contract }

### <span id="rdd"> RDD { #rdd }

```scala
rdd: RDD[T]
```

以下情况会使用：

* 从 `DAGScheduler` 获取（某个 `RDD` 的）[shuffle 依赖和 ResourceProfile](../scheduler/DAGScheduler.md#getShuffleDependenciesAndResourceProfiles) 时
* 调用 `RDD` 的 [getNarrowAncestors](RDD.md#getNarrowAncestors)、[cleanShuffleDependencies](RDD.md#cleanShuffleDependencies)、[firstParent](RDD.md#firstParent)、[parent](RDD.md#parent)、[toDebugString](RDD.md#toDebugString)、[getOutputDeterministicLevel](RDD.md#getOutputDeterministicLevel) 时

## 实现 { #implementations }

* [NarrowDependency](NarrowDependency.md)
* [ShuffleDependency](ShuffleDependency.md)

## 演示 { #demo }

可以通过方法 `RDD.dependencies` 获取 `RDD` 的依赖。

```scala
val myRdd = sc.parallelize(0 to 9).groupBy(_ % 2)
```

```text
scala> myRdd.dependencies.foreach(println)
org.apache.spark.ShuffleDependency@41e38d89
```

```text
scala> myRdd.dependencies.map(_.rdd).foreach(println)
MapPartitionsRDD[6] at groupBy at <console>:39
```

[RDD.toDebugString](RDD.md#toDebugString) 以便于开发者阅读的方式打印 RDD 血缘关系。

```text
scala> println(myRdd.toDebugString)
(16) ShuffledRDD[7] at groupBy at <console>:39 []
 +-(16) MapPartitionsRDD[6] at groupBy at <console>:39 []
    |   ParallelCollectionRDD[5] at parallelize at <console>:39 []
```
