---
tags:
  - DeveloperApi
---

# ShuffledRDD { #shuffledrdd }

`ShuffledRDD` 是一种由键值对构成的 [RDD](RDD.md)，表示 [RDD 血缘关系](lineage.md)中的一个 **shuffle 步骤**（也标志着一个新阶段的开始）。

请求 `ShuffledRDD` [计算分区](#compute)时，它会通过唯一的 [ShuffleDependency](#getDependencies) 获取 [ShuffleHandle](ShuffleDependency.md#shuffleHandle)，再凭该句柄从系统的 [ShuffleManager](../shuffle/ShuffleManager.md) 获取 [ShuffleReader](../shuffle/ShuffleManager.md#getReader)，最后调用 ShuffleReader 的 [read](../shuffle/ShuffleReader.md#read) 读取（合并后的）键值对。

## 创建实例 { #creating-instance }

创建 `ShuffledRDD` 需要以下参数：

* <span id="prev"> [RDD](RDD.md)（键为 `K`、值为 `V`）
* [Partitioner](#part)

以下 RDD 算子会创建 `ShuffledRDD`：

* [OrderedRDDFunctions.sortByKey](OrderedRDDFunctions.md#sortByKey) 和 [OrderedRDDFunctions.repartitionAndSortWithinPartitions](OrderedRDDFunctions.md#repartitionAndSortWithinPartitions)

* [PairRDDFunctions.combineByKeyWithClassTag](PairRDDFunctions.md#combineByKeyWithClassTag) 和 [PairRDDFunctions.partitionBy](PairRDDFunctions.md#partitionBy)

* [RDD.coalesce](spark-rdd-transformations.md#coalesce)（打开标志 `shuffle` 时）

### <span id="part"> Partitioner { #partitioner }

[创建](#creating-instance) `ShuffledRDD` 时需要传入一个 [Partitioner](Partitioner.md)：

* [sortByKey](OrderedRDDFunctions.md#sortByKey) 使用 [RangePartitioner](RangePartitioner.md)
* [coalesce](RDD.md#coalesce) 使用 [HashPartitioner](HashPartitioner.md)
* 以下高层 RDD 算子使用传入的分区器（当它与 RDD 当前的 `Partitioner` 不同时）：
    * [repartitionAndSortWithinPartitions](OrderedRDDFunctions.md#repartitionAndSortWithinPartitions)
    * [combineByKeyWithClassTag](PairRDDFunctions.md#combineByKeyWithClassTag)
    * [partitionBy](PairRDDFunctions.md#partitionBy)

给定的 `Partitioner` 就是这个 `ShuffledRDD` 的 [partitioner](#partitioner)。

以下情况也会使用该 `Partitioner`：

* [getDependencies](#getDependencies)（创建唯一的 [ShuffleDependency](ShuffleDependency.md#partitioner)）
* [getPartitions](#getPartitions)（按 `Partitioner` 的 [numPartitions](Partitioner.md#numPartitions) 创建相同数量的 `ShuffledRDDPartition`）

## <span id="getDependencies"> 依赖 { #dependencies }

??? note "签名"

    ```scala
    getDependencies: Seq[Dependency[_]]
    ```

    `getDependencies` 是 [RDD](RDD.md#getDependencies) 抽象的一部分。

如果定义了[用户指定的 Serializer](#userSpecifiedSerializer)，`getDependencies` 就使用它，否则从当前的 [SerializerManager](../serializer/SerializerManager.md) [获取一个](../serializer/SerializerManager.md#getSerializer)。

`getDependencies` 根据内部标志 [mapSideCombine](#mapSideCombine) 确定键和值的类型（标志打开时为 `K` 和 `C`，否则为 `K` 和 `V`）。

最后，`getDependencies`（用[前一个 RDD](#prev)、[Partitioner](#part) 和该 `Serializer`）创建唯一的 [ShuffleDependency](ShuffleDependency.md)。

## <span id="compute"> 计算分区 { #computing-partition }

??? note "签名"

    ```scala
    compute(
      split: Partition,
      context: TaskContext): Iterator[(K, C)]
    ```

    `compute` 是 [RDD](RDD.md#compute) 抽象的一部分。

`compute` 假定 [ShuffleDependency](ShuffleDependency.md) 是 [dependencies](RDD.md#dependencies) 中的第一个依赖（按 [getDependencies](#getDependencies) 也是唯一的一个）。

`compute` 通过 [SparkEnv](../SparkEnv.md) 访问 [ShuffleManager](../SparkEnv.md#shuffleManager)，并根据以下内容从 [ShuffleManager](../shuffle/ShuffleManager.md) 获取 [ShuffleReader](../shuffle/ShuffleManager.md#getReader)：

ShuffleReader | 值
--------------|------
 [ShuffleHandle](../shuffle/ShuffleHandle.md) | `ShuffleDependency` 的 [ShuffleHandle](ShuffleDependency.md#shuffleHandle)
 `startPartition` | 给定分区 `split` 的[索引](Partition.md#index)
 `endPartition` | `index + 1`

最后，`compute` 调用 `ShuffleReader` 的 [read](../shuffle/ShuffleReader.md#read) 读取类型为 `(K, C)` 的（合并后的）键值对。

## 键、值和合并值的类型 { #key-value-and-combiner-types }

```scala
class ShuffledRDD[K: ClassTag, V: ClassTag, C: ClassTag]
```

[创建](#creating-instance) `ShuffledRDD` 时需要传入一个键为 `K`、值为 `V` 的 [RDD](#prev)。

[计算](#compute)时，`ShuffledRDD` 生成键为 `K`、值为 `C` 的键值对。

## <span id="isBarrier"> 标志 isBarrier { #isbarrier-flag }

`ShuffledRDD` 的标志 [isBarrier](RDD.md#isBarrier) 始终为 `false`。

## <span id="mapSideCombine"><span id="setMapSideCombine"> map 端合并标志 { #map-side-combine-flag }

从 `ShuffledRDD` 获取[依赖](#getDependencies)（始终只有一个）时，`ShuffledRDD` 用 **map 端合并** 标志创建 [ShuffleDependency](ShuffleDependency.md)。

该标志默认关闭（`false`），可以用方法 `setMapSideCombine` 修改。

```scala
setMapSideCombine(
  mapSideCombine: Boolean): ShuffledRDD[K, V, C]
```

转换操作 [PairRDDFunctions.combineByKeyWithClassTag](PairRDDFunctions.md#combineByKeyWithClassTag) 会使用 `setMapSideCombine`，该转换操作默认打开此标志。

## <span id="getPreferredLocations"> 分区的放置偏好 { #placement-preferences-of-partition }

??? note "签名"

    ```scala
    getPreferredLocations(
      partition: Partition): Seq[String]
    ```

    `getPreferredLocations` 是 [RDD](RDD.md#compute) 抽象的一部分。

`getPreferredLocations` 从 `MapOutputTrackerMaster` 获取给定[分区](Partition.md)的[首选位置](../scheduler/MapOutputTrackerMaster.md#getPreferredLocationsForShuffle)（即 map 输出最多的 [BlockManager](../storage/BlockManager.md)）。

`getPreferredLocations` 通过 `SparkEnv` 访问当前的 [MapOutputTrackerMaster](../SparkEnv.md#mapOutputTracker)。

## <span id="ShuffledRDDPartition"> ShuffledRDDPartition { #shuffledrddpartition }

创建 `ShuffledRDDPartition` 时需要传入一个 `index`（即由 [Partitioner](#part) 计算出的分区索引）。

## <span id="userSpecifiedSerializer"> 用户指定的 Serializer { #user-specified-serializer }

唯一的 [ShuffleDependency](ShuffleDependency.md) 依赖所用的、用户指定的 [Serializer](../serializer/Serializer.md)

```scala
userSpecifiedSerializer: Option[Serializer] = None
```

`userSpecifiedSerializer` 默认未定义（`None`），可以用方法 `setSerializer` 修改（转换操作 [PairRDDFunctions.combineByKeyWithClassTag](PairRDDFunctions.md#combineByKeyWithClassTag) 会使用该方法）。

## 演示 { #demos }

### ShuffledRDD 与 coalesce { #shuffledrdd-and-coalesce }

```text
val data = sc.parallelize(0 to 9)
val coalesced = data.coalesce(numPartitions = 4, shuffle = true)
scala> println(coalesced.toDebugString)
(4) MapPartitionsRDD[9] at coalesce at <pastie>:75 []
 |  CoalescedRDD[8] at coalesce at <pastie>:75 []
 |  ShuffledRDD[7] at coalesce at <pastie>:75 []
 +-(16) MapPartitionsRDD[6] at coalesce at <pastie>:75 []
    |   ParallelCollectionRDD[5] at parallelize at <pastie>:74 []
```

### ShuffledRDD 与 sortByKey { #shuffledrdd-and-sortbykey }

```text
val data = sc.parallelize(0 to 9)
val grouped = rdd.groupBy(_ % 2)
val sorted = grouped.sortByKey(numPartitions = 2)
scala> println(sorted.toDebugString)
(2) ShuffledRDD[15] at sortByKey at <console>:74 []
 +-(4) ShuffledRDD[12] at groupBy at <console>:74 []
    +-(4) MapPartitionsRDD[11] at groupBy at <console>:74 []
       |  MapPartitionsRDD[9] at coalesce at <pastie>:75 []
       |  CoalescedRDD[8] at coalesce at <pastie>:75 []
       |  ShuffledRDD[7] at coalesce at <pastie>:75 []
       +-(16) MapPartitionsRDD[6] at coalesce at <pastie>:75 []
          |   ParallelCollectionRDD[5] at parallelize at <pastie>:74 []
```
