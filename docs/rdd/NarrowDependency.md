---
tags:
  - DeveloperApi
---

# NarrowDependency { #narrowdependency }

`NarrowDependency[T]` 是 [Dependency](Dependency.md) 抽象的[扩展](#contract)，用于（[RDD[T]](#rdd) 的）[窄依赖](#implementations)，即[子 RDD 的每个分区只依赖父 RDD 的少量分区](#getParents)。

## 契约 { #contract }

### <span id="getParents"> getParents { #getparents }

```scala
getParents(
  partitionId: Int): Seq[Int]
```

给定子分区所对应的父分区

以下情况会使用：

* 从 `DAGScheduler` 获取（`RDD` 某个分区的）[首选位置](../scheduler/DAGScheduler.md#getPreferredLocsInternal)时

## 实现 { #implementations }

### <span id="OneToOneDependency"> OneToOneDependency { #onetoonedependency }

`OneToOneDependency` 是一种 `NarrowDependency`，它的 [getParents](#getParents) 返回只含给定 `partitionId` 的单元素集合。

```text
val myRdd = sc.parallelize(0 to 9).map((_, 1))

scala> :type myRdd
org.apache.spark.rdd.RDD[(Int, Int)]

scala> myRdd.dependencies.foreach(println)
org.apache.spark.OneToOneDependency@801fe56

import org.apache.spark.OneToOneDependency
val dep = myRdd.dependencies.head.asInstanceOf[OneToOneDependency[(_, _)]]

scala> println(dep.getParents(0))
List(0)

scala> println(dep.getParents(1))
List(1)
```

### <span id="PruneDependency"> PruneDependency { #prunedependency }

`PruneDependency` 是一种 `NarrowDependency`，表示 `PartitionPruningRDD` 对父 RDD 中部分分区的依赖。

### <span id="RangeDependency"> RangeDependency { #rangedependency }

`RangeDependency` 是一种 `NarrowDependency`，表示父 RDD 与子 RDD 中分区范围之间的一对一依赖。

用于 `UnionRDD`（`SparkContext.union`）。

```text
val r1 = sc.range(0, 4)
val r2 = sc.range(5, 9)

val unioned = sc.union(r1, r2)

scala> unioned.dependencies.foreach(println)
org.apache.spark.RangeDependency@76b0e1d9
org.apache.spark.RangeDependency@3f3e51e0

import org.apache.spark.RangeDependency
val dep = unioned.dependencies.head.asInstanceOf[RangeDependency[(_, _)]]

scala> println(dep.getParents(0))
List(0)
```

## 创建实例 { #creating-instance }

创建 `NarrowDependency` 需要以下参数：

* <span id="_rdd"><span id="rdd"> [RDD[T]](RDD.md)

!!! note "抽象类"
    `NarrowDependency` 是一个抽象类，不能直接创建，只能通过[具体的 NarrowDependency](#implementations) 间接创建。
