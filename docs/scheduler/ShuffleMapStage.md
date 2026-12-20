# ShuffleMapStage { #shufflemapstage }

`ShuffleMapStage`，即 *shuffle map 阶段*，简称 *map 阶段*，是一种 [Stage](Stage.md)。

`ShuffleMapStage` 对应并关联一个 [ShuffleDependency](#shuffleDep)。

`ShuffleMapStage` 可以[单独提交](DAGScheduler.md#submitMapStage)，但它通常是物理执行计划中的一个中间步骤，最后一步则是 [ResultStage](ResultStage.md)。

## 创建实例 { #creating-instance }

创建 `ShuffleMapStage` 需要以下参数：

* <span id="id"> 阶段 ID
* <span id="rdd"> [ShuffleDependency](#shuffleDep) 的 [RDD](../rdd/ShuffleDependency.md#rdd)
* <span id="numTasks"> 任务数
* <span id="parents"> 父 [Stage](Stage.md)
* <span id="firstJobId"> 第一个作业 ID，即创建它的 [ActiveJob](ActiveJob.md) 的 ID
* <span id="callSite"> `CallSite`
* <span id="shuffleDep"> [ShuffleDependency](../rdd/ShuffleDependency.md)
* <span id="mapOutputTrackerMaster"> [MapOutputTrackerMaster](MapOutputTrackerMaster.md)
* <span id="resourceProfileId"> 资源配置 ID

以下情况会创建 `ShuffleMapStage`：

* 请求 `DAGScheduler` [为 ShuffleDependency 制订执行计划](DAGScheduler.md#createShuffleMapStage)时

## <span id="findMissingPartitions"> 缺失的分区 { #missing-partitions }

```scala
findMissingPartitions(): Seq[Int]
```

`findMissingPartitions` 从 [MapOutputTrackerMaster](#mapOutputTrackerMaster) 获取 [ShuffleDependency](#shuffleDep) [缺失的分区](MapOutputTrackerMaster.md#findMissingPartitions)并返回。

如果获取不到，即 `MapOutputTrackerMaster` 没有跟踪该 `ShuffleDependency`，`findMissingPartitions` 就认为所有[分区](Stage.md#numPartitions)都缺失。

`findMissingPartitions` 是 [Stage](Stage.md#findMissingPartitions) 抽象的一部分。

## ShuffleMapStage 就绪 { #shufflemapstage-ready }

“执行”时，`ShuffleMapStage` 会为 reduce 任务保存 **map 输出文件**。

当[所有分区的 shuffle map 输出都可用](#isAvailable)时，`ShuffleMapStage` 被视为 **就绪**，也称为 *已完成* 或 *可用*。

### <span id="isAvailable"> isAvailable { #isavailable }

```scala
isAvailable: Boolean
```

当 `ShuffleMapStage` 已就绪且所有分区都有 shuffle 输出，即 [numAvailableOutputs](#numAvailableOutputs) 正好等于 [numPartitions](Stage.md#numPartitions) 时，`isAvailable` 为 `true`。

以下情况会使用 `isAvailable`：

* 调用 `DAGScheduler` 的 [getMissingParentStages](DAGScheduler.md#getMissingParentStages)、[handleMapStageSubmitted](DAGScheduler.md#handleMapStageSubmitted)、[submitMissingTasks](DAGScheduler.md#submitMissingTasks)、[processShuffleMapStageCompletion](DAGScheduler.md#processShuffleMapStageCompletion)、[markMapStageJobsAsFinished](DAGScheduler.md#markMapStageJobsAsFinished) 和 [stageDependsOn](DAGScheduler.md#stageDependsOn) 时

### <span id="numAvailableOutputs"> 可用输出数 { #available-outputs }

```scala
numAvailableOutputs: Int
```

`numAvailableOutputs` 针对 [ShuffleDependency](#shuffleDep) 的 [shuffleId](../rdd/ShuffleDependency.md#shuffleId)，调用 [MapOutputTrackerMaster](#mapOutputTrackerMaster) 的 [getNumAvailableOutputs](MapOutputTrackerMaster.md#getNumAvailableOutputs)。

以下情况会使用 `numAvailableOutputs`：

* 调用 `DAGScheduler` 的 [submitMissingTasks](DAGScheduler.md#submitMissingTasks) 时
* 调用 `ShuffleMapStage` 的 [isAvailable](#isAvailable) 时

## <span id="_mapStageJobs"><span id="mapStageJobs"> 活跃作业 { #active-jobs }

`ShuffleMapStage` 定义了 [ActiveJob](ActiveJob.md) 的内部注册表 `_mapStageJobs`，用来跟踪为单独执行该阶段而提交的作业。

[addActiveJob](#addActiveJob) 会注册（即 *添加*）新作业。

[removeActiveJob](#removeActiveJob) 会注销（即 *移除*）活跃作业。

### <span id="addActiveJob"> addActiveJob { #addactivejob }

```scala
addActiveJob(
  job: ActiveJob): Unit
```

`addActiveJob` 把给定的 [ActiveJob](ActiveJob.md) 添加到 [_mapStageJobs](#_mapStageJobs) 列表的最前面。

以下情况会使用 `addActiveJob`：

* 调用 `DAGScheduler` 的 [handleMapStageSubmitted](DAGScheduler.md#handleMapStageSubmitted) 时

### <span id="removeActiveJob"> removeActiveJob { #removeactivejob }

```scala
removeActiveJob(
  job: ActiveJob): Unit
```

`removeActiveJob` 从注册表 [_mapStageJobs](#_mapStageJobs) 中移除该 [ActiveJob](ActiveJob.md)。

以下情况会使用 `removeActiveJob`：

* 调用 `DAGScheduler` 的 [cleanupStateForJobAndIndependentStages](DAGScheduler.md#cleanupStateForJobAndIndependentStages) 时

### <span id="mapStageJobs"> mapStageJobs { #mapstagejobs }

```scala
mapStageJobs: Seq[ActiveJob]
```

`mapStageJobs` 返回 [_mapStageJobs](#_mapStageJobs) 列表。

以下情况会使用 `mapStageJobs`：

* 调用 `DAGScheduler` 的 [markMapStageJobsAsFinished](DAGScheduler.md#markMapStageJobsAsFinished) 时

## 演示：共享 ShuffleMapStage { #demo-shufflemapstage-sharing }

如果多个作业复用相同的 RDD，`ShuffleMapStage` 就可以在这些作业之间共享。

![跳过的阶段是已经计算过的 ShuffleMapStage](../images/scheduler/dagscheduler-webui-skipped-stages.png)

```scala
val keyValuePairs = sc.parallelize(0 to 5).map((_, 1))
val rdd = keyValuePairs.sortByKey()  // (1)

scala> println(rdd.toDebugString)
(6) ShuffledRDD[4] at sortByKey at <console>:39 []
 +-(16) MapPartitionsRDD[1] at map at <console>:39 []
    |   ParallelCollectionRDD[0] at parallelize at <console>:39 []

rdd.count  // (2)
rdd.count  // (3)
```

1. 在 `sortByKey()` 处发生 shuffle
1. 提交一个包含两个阶段的作业，两个阶段都要执行
1. 特意再次执行上一个行动操作，提交一个包含两个阶段的新作业。其中一个阶段已经计算过，因此可由两个作业共享

## Map 输出文件 { #map-output-files }

`ShuffleMapStage` 为 shuffle 写出 **map 输出文件**。
