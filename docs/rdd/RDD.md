---
title: RDD
subtitle: 弹性分布式数据集
---

# RDD：分布式计算的描述 { #rdd-description-of-distributed-computation }

`RDD[T]` 是[容错的弹性分布式数据集](#implementations)的[抽象](#contract)。这些数据集仅描述如何对分布式记录集合进行计算，其中每条记录的类型为 `T`。

## 契约 { #contract }

### 计算分区 { #compute }

```scala
compute(
  split: Partition,
  context: TaskContext): Iterator[T]
```

使用 [TaskContext](../scheduler/TaskContext.md) 计算输入的 [Partition](Partition.md)，生成类型为 `T` 的值

参见：

* [LocalCheckpointRDD](LocalCheckpointRDD.md#compute)
* [MapPartitionsRDD](MapPartitionsRDD.md#compute)
* [ReliableCheckpointRDD](ReliableCheckpointRDD.md#compute)
* [ShuffledRDD](ShuffledRDD.md#compute)

以下情况会使用：

* 调用 `RDD` 的 [computeOrReadCheckpoint](#computeOrReadCheckpoint) 时

### 分区 { #getPartitions }

```scala
getPartitions: Array[Partition]
```

这个 `RDD` 的 [Partition](Partition.md)

参见：

* [LocalCheckpointRDD](LocalCheckpointRDD.md#getPartitions)
* [MapPartitionsRDD](MapPartitionsRDD.md#getPartitions)
* [ReliableCheckpointRDD](ReliableCheckpointRDD.md#getPartitions)
* [ShuffledRDD](ShuffledRDD.md#getPartitions)

以下情况会使用：

* 获取 `RDD` 的 [partitions](#partitions) 时

## 实现 { #implementations }

* [CheckpointRDD](CheckpointRDD.md)
* [CoalescedRDD](CoalescedRDD.md)
* [CoGroupedRDD](CoGroupedRDD.md)
* [HadoopRDD](HadoopRDD.md)
* [MapPartitionsRDD](MapPartitionsRDD.md)
* [NewHadoopRDD](NewHadoopRDD.md)
* [ParallelCollectionRDD](ParallelCollectionRDD.md)
* [ReliableCheckpointRDD](ReliableCheckpointRDD.md)
* [ShuffledRDD](ShuffledRDD.md)
* *其他*

## 创建实例 { #creating-instance }

创建 `RDD` 需要以下参数：

* <span id="_sc"> [SparkContext](../SparkContext.md)
* <span id="deps"> [依赖](Dependency.md)（在这个 RDD 之前必须成功计算的 **父 RDD**）

??? note "抽象类"
    `RDD` 是一个抽象类，不能直接创建，只能通过[具体的 RDD](#implementations) 间接创建。

## 屏障 RDD { #barrier-rdd }

**屏障 RDD** 是打开了标志 [isBarrier](#isBarrier) 的 `RDD`。

[ShuffledRDD](ShuffledRDD.md) 永远不可能是屏障 RDD，因为它覆盖了方法 [isBarrier](ShuffledRDD.md#isBarrier)，使其始终为 `false`。

### isBarrier { #isBarrier }

```scala
isBarrier(): Boolean
```

`isBarrier` 取 [isBarrier_](#isBarrier_) 的值。

---

以下情况会使用 `isBarrier`：

* 调用 `DAGScheduler` 的 [submitMissingTasks](../scheduler/DAGScheduler.md#submitMissingTasks) 时（为 [ShuffleMapStage](../scheduler/ShuffleMapStage.md) 创建 [ShuffleMapTask](../scheduler/ShuffleMapTask.md#isBarrier)，或为 [ResultStage](../scheduler/ResultStage.md) 创建 [ResultTask](../scheduler/ResultTask.md#isBarrier)）
* [创建](../storage/RDDInfo.md#isBarrier) `RDDInfo` 时
* 调用 `ShuffleDependency` 的 [canShuffleMergeBeEnabled](ShuffleDependency.md#canShuffleMergeBeEnabled) 时
* 调用 `DAGScheduler` 的 [checkBarrierStageWithRDDChainPattern](../scheduler/DAGScheduler.md#checkBarrierStageWithRDDChainPattern)、[checkBarrierStageWithDynamicAllocation](../scheduler/DAGScheduler.md#checkBarrierStageWithDynamicAllocation)、[checkBarrierStageWithNumSlots](../scheduler/DAGScheduler.md#checkBarrierStageWithNumSlots)、[handleTaskCompletion](../scheduler/DAGScheduler.md#handleTaskCompletion) 时（在 `FetchFailed` 情况下把 map 阶段标记为损坏）

### isBarrier\_ { #isBarrier_ }

```scala
isBarrier_ : Boolean // (1)!
```

1. `@transient protected lazy val`

如果[父 RDD](Dependency.md#rdd)（通过 [ShuffleDependency](ShuffleDependency.md) 关联的除外）中至少有一个[屏障 RDD](#isBarrier)，`isBarrier_` 就为 `true`。

!!! note
    `PythonRDD` 和 [MapPartitionsRDD](MapPartitionsRDD.md#isBarrier_) 覆盖了 `isBarrier_`，二者都接受标志 `isFromBarrier`。

## ResourceProfile（阶段级调度） { #resourceProfile }

可以用方法 [RDD.withResources](#withResources) 为 `RDD` 分配 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md)。

```scala
val rdd: RDD[_] = ...
rdd
  .withResources(...) // request resources for a computation
  .mapPartitions(...) // the computation
```

`RDD` 用内部字段 `resourceProfile` 保存 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md)，它最初未定义。

可以用方法 [RDD.getResourceProfile](#getResourceProfile) 获取该 `ResourceProfile`。

### withResources { #withResources }

```scala
withResources(
  rp: ResourceProfile): this.type
```

`withResources` 把给定的 [ResourceProfile](../stage-level-scheduling/ResourceProfile.md) 设为 [resourceProfile](#resourceProfile)，并请求 [ResourceProfileManager](../SparkContext.md#resourceProfileManager) [添加该资源配置](../stage-level-scheduling/ResourceProfileManager.md#addResourceProfile)。

### getResourceProfile { #getResourceProfile }

```scala
getResourceProfile(): ResourceProfile
```

`getResourceProfile` 返回 [resourceProfile](#resourceProfile)（如已定义），否则返回 `null`。

---

以下情况会使用 `getResourceProfile`：

* 从 `DAGScheduler` 获取 [RDD 的 ShuffleDependency 和 ResourceProfile](../scheduler/DAGScheduler.md#getShuffleDependenciesAndResourceProfiles) 时

## 首选位置（分区的放置偏好） { #preferredLocations }

```scala
preferredLocations(
  split: Partition): Seq[String]
```

??? note "final 方法"
    `preferredLocations` 是 Scala 的 **final 方法**，不能在[子类](#implementations)中覆盖。

    详见 [Scala 语言规范]({{ scala.spec }}/05-classes-and-objects.html#final)。

如果这个 `RDD` 已生成检查点，`preferredLocations` 会从 [CheckpointRDD](#checkpointRDD) 获取给定 [Partition](Partition.md) 的[首选位置](#getPreferredLocations)，否则调用 [getPreferredLocations](#getPreferredLocations)。

---

`preferredLocations` 是一个模板方法，它使用 [getPreferredLocations](#getPreferredLocations)，自定义 `RDD` 可以覆盖后者，自行指定放置偏好。

---

以下情况会使用 `preferredLocations`：

* 从 `DAGScheduler` 获取[首选位置](../scheduler/DAGScheduler.md#getPreferredLocs)时

## 分区 { #partitions }

```scala
partitions: Array[Partition]
```

??? note "final 方法"
    `partitions` 是 Scala 的 **final 方法**，不能在[子类](#implementations)中覆盖。

    详见 [Scala 语言规范]({{ scala.spec }}/05-classes-and-objects.html#final)。

如果这个 `RDD` 已生成检查点，`partitions` 会从 [CheckpointRDD](#checkpointRDD) 获取分区。

否则（这个 `RDD` 尚未生成检查点），`partitions` 调用 [getPartitions](#getPartitions)（并把结果缓存在 [partitions_](#partitions_) 中）。

!!! note
    `getPartitions` 是一个抽象方法，自定义 `RDD` 必须提供它。

---

`partitions` 有这样的性质：每个分区的内部索引应等于它在这个 `RDD` 中的位置。

---

以下情况会使用 `partitions`：

* 调用 `DAGScheduler` 的 [getPreferredLocsInternal](../scheduler/DAGScheduler.md#getPreferredLocsInternal) 时
* 请求 `SparkContext` [运行作业](../SparkContext.md#runJob)时
* *其他*

## dependencies { #dependencies }

```scala
dependencies: Seq[Dependency[_]]
```

??? note "final 方法"
    `dependencies` 是 Scala 的 **final 方法**，不能在[子类](#implementations)中覆盖。

    详见 [Scala 语言规范]({{ scala.spec }}/05-classes-and-objects.html#final)。

`dependencies` 根据 [checkpointRDD](#checkpointRDD)（以及 [CheckpointRDD](#CheckpointRDD) 是否可用）分支处理。

[CheckpointRDD](#CheckpointRDD) 可用时（这个 `RDD` 已生成检查点），`dependencies` 返回一个指向该 `CheckpointRDD` 的 [OneToOneDependency](Dependency.md#OneToOneDependency)。

否则（这个 `RDD` 尚未生成检查点），`dependencies` 调用 [getDependencies](#getDependencies)（并把结果缓存在 [dependencies_](#dependencies_) 中）。

!!! note
    `getDependencies` 是一个抽象方法，自定义 `RDD` 必须提供它。

## 可靠检查点 { #checkpoint }

```scala
checkpoint(): Unit
```

!!! note "公共 API"
    `checkpoint` 是公共 API 的一部分。

??? warning "过程"
    `checkpoint` 是一个过程（返回 `Unit`），所以 *过程里发生的事，就留在过程里*（化用[内华达州拉斯维加斯以前的广告语](https://idioms.thefreedictionary.com/what+happens+in+Vegas+stays+in+Vegas)）。

`checkpoint`（用这个 `RDD`）新建一个 [ReliableRDDCheckpointData](ReliableRDDCheckpointData.md)，并保存到字段 [checkpointData](#checkpointData) 中。

如果字段 [checkpointData](#checkpointData) 已经定义，`checkpoint` 什么也不做。

没有指定[检查点目录](../SparkContext.md#checkpointDir)时，`checkpoint` 抛出 `SparkException`：

```text
Checkpoint directory has not been set in the SparkContext
```

## RDDCheckpointData { #checkpointData }

```scala
checkpointData: Option[RDDCheckpointData[T]]
```

`RDD` 定义了内部字段 `checkpointData`，用于保存（类型参数与这个 `RDD` 相同的）[RDDCheckpointData[T]](RDDCheckpointData.md)。

[创建](#creating-instance)这个 `RDD` 时，字段 `checkpointData` 最初未定义（`None`），执行以下 `RDD` API 算子后，该字段可能有值：

RDD 算子 | RDDCheckpointData
-------------|------------------
 [RDD.checkpoint](#checkpoint) | [ReliableRDDCheckpointData](ReliableRDDCheckpointData.md)
 [RDD.localCheckpoint](#localCheckpoint) | [LocalRDDCheckpointData](LocalRDDCheckpointData.md)

以下情况会使用 `checkpointData`：

* [isCheckpointedAndMaterialized](#isCheckpointedAndMaterialized)
* [isLocallyCheckpointed](#isLocallyCheckpointed)
* [isReliablyCheckpointed](#isReliablyCheckpointed)
* [getCheckpointFile](#getCheckpointFile)
* [doCheckpoint](#doCheckpoint)

### <span id="CheckpointRDD"> CheckpointRDD { #checkpointRDD }

```scala
checkpointRDD: Option[CheckpointRDD[T]]
```

`checkpointRDD` 返回 [RDDCheckpointData](#checkpointData) 的 [CheckpointRDD](RDDCheckpointData.md#checkpointRDD)（如已定义，即这个 `RDD` 已生成检查点）。

---

以下情况会使用 `checkpointRDD`：

* 获取 `RDD` 的 [dependencies](#dependencies)、[partitions](#partitions) 和[首选位置](#preferredLocations)时（这些都是 *final* 方法！）

## doCheckpoint { #doCheckpoint }

```scala
doCheckpoint(): Unit
```

!!! note "RDD.doCheckpoint、SparkContext.runJob 和 Dataset.checkpoint"
    每次（用 [SparkContext.runJob](../SparkContext.md#runJob)）提交 Spark 作业时，都会调用 `doCheckpoint`。

    至少我觉得这一点相当有意思。

    启用标志 `eager` 后，执行算子 `Dataset.checkpoint`（[Spark SQL]({{ book.spark_sql }}/Dataset/#checkpoint)）会触发 `doCheckpoint`。执行该算子本身就很可能在底层 RDD 上触发一个或多个 Spark 作业。

??? warning "过程"
    `doCheckpoint` 是一个过程（返回 `Unit`），所以 *过程里发生的事，就留在过程里*（化用[内华达州拉斯维加斯以前的广告语](https://idioms.thefreedictionary.com/what+happens+in+Vegas+stays+in+Vegas)）。

??? note "checkpointData 未定义时什么也不做"
    我的理解是，除非定义了 [RDDCheckpointData](#checkpointData)，否则 `doCheckpoint` 什么也不做（*空操作*）。

`doCheckpoint` 在 [checkpoint](RDDOperationScope.md#withScope) 作用域中执行以下所有步骤。

`doCheckpoint` 打开标志 [doCheckpointCalled](#doCheckpointCalled)（防止重复执行）。

`doCheckpoint` 根据 [RDDCheckpointData](#checkpointData) 是否已定义分支处理：

1. 定义了 `RDDCheckpointData` 时，`doCheckpoint` 检查标志 [checkpointAllMarkedAncestors](#checkpointAllMarkedAncestors)：如果已打开，就从各[依赖](#dependencies)获取 [RDD](Dependency.md#rdd)，再调用这些 RDD 自己的 [doCheckpoint](#doCheckpoint)；否则调用 [RDDCheckpointData](#checkpointData) 的 [checkpoint](RDDCheckpointData.md#checkpoint)。

1. 没有定义 [RDDCheckpointData](#checkpointData) 时，`doCheckpoint` 从（这个 RDD 的）各[依赖](#dependencies)获取 [RDD](Dependency.md#rdd)，再（递归地）调用这些 RDD 自己的 [doCheckpoint](#doCheckpoint)。

!!! note
    定义了 `RDDCheckpointData` 时，是否对各[依赖](#dependencies)调用 [doCheckpoint](#doCheckpoint) 由标志 [checkpointAllMarkedAncestors](#checkpointAllMarkedAncestors) 控制。

如果[之前已调用过](#doCheckpointCalled)，`doCheckpoint` 会跳过执行。

!!! note "CheckpointRDD"
    [CheckpointRDD](CheckpointRDD.md) 不会再次设置检查点，即使请求它这样做，它也不会执行任何操作。

---

以下情况会使用 `doCheckpoint`：

* 请求 `SparkContext` [同步运行作业](../SparkContext.md#runJob)时

## <span id="iterator"> iterator { #iterator }

```scala
iterator(
  split: Partition,
  context: TaskContext): Iterator[T]
```

`iterator`……FIXME

!!! note "final 方法"
    `iterator` 是 `final` 方法，不能在子类中覆盖。参见 [Scala 语言规范]({{ scala.spec }})中的 [5.2.6 final]({{ scala.spec }}/05-classes-and-objects.html)。

### <span id="getOrCompute"> getOrCompute { #getorcompute }

```scala
getOrCompute(
  partition: Partition,
  context: TaskContext): Iterator[T]
```

`getOrCompute`……FIXME

### <span id="computeOrReadCheckpoint"> computeOrReadCheckpoint { #computeorreadcheckpoint }

```scala
computeOrReadCheckpoint(
  split: Partition,
  context: TaskContext): Iterator[T]
```

`computeOrReadCheckpoint`……FIXME

## <span id="toDebugString"> 调试递归依赖 { #debugging-recursive-dependencies }

```scala
toDebugString: String
```

`toDebugString` 返回 [RDD 血缘图](lineage.md)。

```text
val wordCount = sc.textFile("README.md")
  .flatMap(_.split("\\s+"))
  .map((_, 1))
  .reduceByKey(_ + _)

scala> println(wordCount.toDebugString)
(2) ShuffledRDD[21] at reduceByKey at <console>:24 []
 +-(2) MapPartitionsRDD[20] at map at <console>:24 []
    |  MapPartitionsRDD[19] at flatMap at <console>:24 []
    |  README.md MapPartitionsRDD[18] at textFile at <console>:24 []
    |  README.md HadoopRDD[17] at textFile at <console>:24 []
```

`toDebugString` 用缩进表示 shuffle 边界。

圆括号中的数字表示每个阶段的并行度，例如上面输出中的 `(2)`。

```text
scala> println(wordCount.getNumPartitions)
2
```

启用 [spark.logLineage](../configuration-properties.md#spark.logLineage) 后，执行行动操作时会打印 `toDebugString` 的返回值。

```text
$ ./bin/spark-shell --conf spark.logLineage=true

scala> sc.textFile("README.md", 4).count
...
15/10/17 14:46:42 INFO SparkContext: Starting job: count at <console>:25
15/10/17 14:46:42 INFO SparkContext: RDD's recursive dependencies:
(4) MapPartitionsRDD[1] at textFile at <console>:25 []
 |  README.md HadoopRDD[0] at textFile at <console>:25 []
```

## <span id="coalesce"> coalesce { #coalesce }

```scala
coalesce(
  numPartitions: Int,
  shuffle: Boolean = false,
  partitionCoalescer: Option[PartitionCoalescer] = Option.empty)
  (implicit ord: Ordering[T] = null): RDD[T]
```

`coalesce`……FIXME

---

以下情况会使用 `coalesce`：

* 使用高层算子 [RDD.repartition](#repartition) 时

## 隐式方法 { #implicit-methods }

### <span id="rddToOrderedRDDFunctions"> rddToOrderedRDDFunctions { #rddtoorderedrddfunctions }

```scala
rddToOrderedRDDFunctions[K : Ordering : ClassTag, V: ClassTag](
  rdd: RDD[(K, V)]): OrderedRDDFunctions[K, V, (K, V)]
```

`rddToOrderedRDDFunctions` 是一个 Scala 隐式方法，创建一个 [OrderedRDDFunctions](OrderedRDDFunctions.md)。

以下情况会（隐式地）使用 `rddToOrderedRDDFunctions`：

* [RDD.sortBy](spark-rdd-transformations.md#sortBy)
* [PairRDDFunctions.combineByKey](PairRDDFunctions.md#combineByKey)

## withScope { #withScope }

```scala
withScope[U](
  body: => U): U
```

`withScope` 用这个 [SparkContext](#sc) 执行 [withScope](RDDOperationScope.md#withScope)。

!!! note
    大多数（甚至全部）`RDD` API 算子都会使用 `withScope`。

## mapPartitionsWithEvaluator { #mapPartitionsWithEvaluator }

```scala
mapPartitionsWithEvaluator[U: ClassTag](
  evaluatorFactory: PartitionEvaluatorFactory[T, U]): RDD[U]
```

`mapPartitionsWithEvaluator` 用这个 `RDD` 和给定的 [PartitionEvaluatorFactory](../PartitionEvaluatorFactory.md) 创建一个 [MapPartitionsWithEvaluatorRDD](MapPartitionsWithEvaluatorRDD.md)。

## zipPartitionsWithEvaluator { #zipPartitionsWithEvaluator }

```scala
zipPartitionsWithEvaluator[U: ClassTag](
  rdd2: RDD[T],
  evaluatorFactory: PartitionEvaluatorFactory[T, U]): RDD[U]
```

`zipPartitionsWithEvaluator` 用这个 `RDD`、给定的 `RDD` 和 [PartitionEvaluatorFactory](../PartitionEvaluatorFactory.md) 创建一个 [ZippedPartitionsWithEvaluatorRDD](ZippedPartitionsWithEvaluatorRDD.md)。

<!---
## Review Me

== [[storageLevel]][[getStorageLevel]] StorageLevel

RDD can have a storage:StorageLevel.md[StorageLevel] specified. The default StorageLevel is storage:StorageLevel.md#NONE[NONE].

storageLevel can be specified using <<persist, persist>> method.

storageLevel becomes NONE again after <<unpersist, unpersisting>>.

The current StorageLevel is available using `getStorageLevel` method.

[source, scala]
----
getStorageLevel: StorageLevel
----

== [[id]] Unique Identifier

[source, scala]
----
id: Int
----

id is an *unique identifier* (aka *RDD ID*) in the given <<_sc, SparkContext>>.

id requests the <<sc, SparkContext>> for SparkContext.md#newRddId[newRddId] right when RDD is created.

== [[getOrCompute]] Getting Or Computing RDD Partition

[source, scala]
----
getOrCompute(
  partition: Partition,
  context: TaskContext): Iterator[T]
----

`getOrCompute` creates a storage:BlockId.md#RDDBlockId[RDDBlockId] for the <<id, RDD id>> and the [partition index](Partition.md#index).

`getOrCompute` requests the `BlockManager` to storage:BlockManager.md#getOrElseUpdate[getOrElseUpdate] for the block ID (with the <<storageLevel, storage level>> and the `makeIterator` function).

NOTE: `getOrCompute` uses core:SparkEnv.md#get[SparkEnv] to access the current core:SparkEnv.md#blockManager[BlockManager].

[[getOrCompute-readCachedBlock]]
`getOrCompute` records whether...FIXME (readCachedBlock)

`getOrCompute` branches off per the response from the storage:BlockManager.md#getOrElseUpdate[BlockManager] and whether the internal `readCachedBlock` flag is now on or still off. In either case, `getOrCompute` creates an spark-InterruptibleIterator.md[InterruptibleIterator].

NOTE: spark-InterruptibleIterator.md[InterruptibleIterator] simply delegates to a wrapped internal `Iterator`, but allows for [task killing functionality](../scheduler/TaskContext.md#isInterrupted).

For a `BlockResult` available and `readCachedBlock` flag on, `getOrCompute`...FIXME

For a `BlockResult` available and `readCachedBlock` flag off, `getOrCompute`...FIXME

NOTE: The `BlockResult` could be found in a local block manager or fetched from a remote block manager. It may also have been stored (persisted) just now. In either case, the `BlockResult` is available (and storage:BlockManager.md#getOrElseUpdate[BlockManager.getOrElseUpdate] gives a `Left` value with the `BlockResult`).

For `Right(iter)` (regardless of the value of `readCachedBlock` flag since...FIXME), `getOrCompute`...FIXME

NOTE: storage:BlockManager.md#getOrElseUpdate[BlockManager.getOrElseUpdate] gives a `Right(iter)` value to indicate an error with a block.

NOTE: `getOrCompute` is used on Spark executors.

NOTE: `getOrCompute` is used exclusively when RDD is requested for the <<iterator, iterator over values in a partition>>.

== [[checkpointRDD]] Getting CheckpointRDD

[source, scala]
----
checkpoint Option[CheckpointRDD[T]]
----

checkpointRDD gives the CheckpointRDD from the <<checkpointData, checkpointData>> internal registry if available (if the RDD was checkpointed).

checkpointRDD is used when RDD is requested for the <<dependencies, dependencies>>, <<partitions, partitions>> and <<preferredLocations, preferredLocations>>.

== [[isCheckpointedAndMaterialized]] isCheckpointedAndMaterialized Method

[source, scala]
----
isCheckpointedAndMaterialized: Boolean
----

isCheckpointedAndMaterialized...FIXME

isCheckpointedAndMaterialized is used when RDD is requested to <<computeOrReadCheckpoint, computeOrReadCheckpoint>>, <<localCheckpoint, localCheckpoint>> and <<isCheckpointed, isCheckpointed>>.

== [[getNarrowAncestors]] getNarrowAncestors Method

[source, scala]
----
getNarrowAncestors: Seq[RDD[_]]
----

getNarrowAncestors...FIXME

getNarrowAncestors is used when StageInfo is requested to [fromStage](../scheduler/StageInfo.md#fromStage).

== [[persist]] Persisting RDD

[source, scala]
----
persist(): this.type
persist(
  newLevel: StorageLevel): this.type
----

Refer to spark-rdd-caching.md#persist[Persisting RDD].

== [[persist-internal]] persist Internal Method

[source, scala]
----
persist(
  newLevel: StorageLevel,
  allowOverride: Boolean): this.type
----

persist...FIXME

persist (private) is used when RDD is requested to <<persist, persist>> and <<localCheckpoint, localCheckpoint>>.

== [[computeOrReadCheckpoint]] Computing Partition or Reading From Checkpoint

[source, scala]
----
computeOrReadCheckpoint(
  split: Partition,
  context: TaskContext): Iterator[T]
----

computeOrReadCheckpoint reads `split` partition from a checkpoint (<<isCheckpointedAndMaterialized, if available already>>) or <<compute, computes it>> yourself.

computeOrReadCheckpoint is used when RDD is requested to <<iterator, compute records for a partition>> or <<getOrCompute, getOrCompute>>.
-->
