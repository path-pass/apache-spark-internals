# MapOutputTrackerMaster { #mapoutputtrackermaster }

`MapOutputTrackerMaster` 是 driver 上的 [MapOutputTracker](MapOutputTracker.md)。

`MapOutputTrackerMaster` 是 [shuffle map 输出位置](#shuffleStatuses)的权威来源。

## 创建实例 { #creating-instance }

创建 `MapOutputTrackerMaster` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* [BroadcastManager](#broadcastManager)
* <span id="isLocal"> `isLocal` 标志，表示 `MapOutputTrackerMaster` 是以本地模式运行，还是在集群中运行

创建时，`MapOutputTrackerMaster` 会在 [map-output-dispatcher 线程池](#threadpool)上启动[分发线程](#MessageLoop)。

以下情况会创建 `MapOutputTrackerMaster`：

* 使用 `SparkEnv` 工具[为 driver 创建 SparkEnv](../SparkEnv.md#create) 时

## <span id="maxRpcMessageSize"> maxRpcMessageSize { #maxrpcmessagesize }

`maxRpcMessageSize` 是……FIXME

## <span id="broadcastManager"><span id="BroadcastManager"> BroadcastManager { #broadcastmanager }

创建 `MapOutputTrackerMaster` 时需要传入一个 [BroadcastManager](../broadcast-variables/BroadcastManager.md)。

## <span id="shuffleStatuses"> Shuffle Map 输出状态注册表 { #shuffle-map-output-status-registry }

`MapOutputTrackerMaster` 使用一个内部注册表，按 shuffle 阶段保存 [ShuffleStatus](ShuffleStatus.md)。

`DAGScheduler` 为 [ShuffleDependency](../rdd/ShuffleDependency.md) [创建 ShuffleMapStage](DAGScheduler.md#createShuffleMapStage) 时，会请求 `MapOutputTrackerMaster` [注册 shuffle](#registerShuffle)，此时 `MapOutputTrackerMaster` 会添加一个新的 shuffle。

以下情况 `MapOutputTrackerMaster` 会使用该注册表：

* [registerMapOutput](#registerMapOutput)

* [getStatistics](#getStatistics)

* [MessageLoop](#MessageLoop)

* [unregisterMapOutput](#unregisterMapOutput), [unregisterAllMapOutput](#unregisterAllMapOutput), [unregisterShuffle](#unregisterShuffle), [removeOutputsOnHost](#removeOutputsOnHost), [removeOutputsOnExecutor](#removeOutputsOnExecutor), [containsShuffle](#containsShuffle), [getNumAvailableOutputs](#getNumAvailableOutputs), [findMissingPartitions](#findMissingPartitions), [getLocationsWithLargestOutputs](#getLocationsWithLargestOutputs), [getMapSizesByExecutorId](#getMapSizesByExecutorId)

调用 `MapOutputTrackerMaster` 的 [stop](#stop) 时，会移除（*清空*）所有 shuffle。

## 配置属性 { #configuration-properties }

`MapOutputTrackerMaster` 使用以下配置属性：

* <span id="spark.shuffle.mapOutput.minSizeForBroadcast"><span id="minSizeForBroadcast"> [spark.shuffle.mapOutput.minSizeForBroadcast](../configuration-properties.md#spark.shuffle.mapOutput.minSizeForBroadcast)

* <span id="spark.shuffle.mapOutput.dispatcher.numThreads"> [spark.shuffle.mapOutput.dispatcher.numThreads](../configuration-properties.md#spark.shuffle.mapOutput.dispatcher.numThreads)

* <span id="spark.shuffle.reduceLocality.enabled"><span id="shuffleLocalityEnabled"> [spark.shuffle.reduceLocality.enabled](../configuration-properties.md#spark.shuffle.reduceLocality.enabled)

## <span id="SHUFFLE_PREF_MAP_THRESHOLD"><span id="SHUFFLE_PREF_REDUCE_THRESHOLD"> 首选位置的 Map 和 Reduce 任务数阈值 { #map-and-reduce-task-thresholds-for-preferred-locations }

启用 [spark.shuffle.reduceLocality.enabled](#shuffleLocalityEnabled) 后，请求 `MapOutputTrackerMaster` [计算首选位置](#getPreferredLocationsForShuffle)时，map 任务数和 reduce 任务数的阈值均硬编码为 1000。

## <span id="REDUCER_PREF_LOCS_FRACTION"> Reduce 任务首选位置的 Map 输出阈值 { #map-output-threshold-for-preferred-location-of-reduce-tasks }

`MapOutputTrackerMaster` 将比例阈值设为 `0.2`。只有当某个位置上的 map 输出占 map 输出总量的比例达到该阈值时，该位置才会被视为 reduce 任务的首选位置。

调大这个值会使首选位置更加集中，在这些位置上可以从本地读取大部分数据。但如果这些位置繁忙，调度延迟可能会增加。

从 `MapOutputTrackerMaster` 获取 [shuffle RDD 的首选位置](#getPreferredLocationsForShuffle)时会使用这个比例。

## <span id="mapOutputRequests"><span id="GetMapOutputMessage"> GetMapOutputMessage 队列 { #getmapoutputmessage-queue }

`MapOutputTrackerMaster` 使用一个阻塞队列，即 Java [LinkedBlockingQueue]({{ java.api }}/java/util/concurrent/LinkedBlockingQueue.html)，保存 map 输出状态请求。

```scala
GetMapOutputMessage(
  shuffleId: Int,
  context: RpcCallContext)
```

`GetMapOutputMessage` 保存 shuffle ID 和调用方的 `RpcCallContext`。

请求 `MapOutputTrackerMaster` [发布 GetMapOutputMessage](#post) 时，会把新的 `GetMapOutputMessage` 加入该队列。

`MapOutputTrackerMaster` 使用 [MessageLoop 分发线程](#MessageLoop)处理 `GetMapOutputMessages`。

## <span id="MessageLoop"><span id="run"> MessageLoop 分发线程 { #messageloop-dispatcher-thread }

`MessageLoop` 是一个执行线程，负责处理 [GetMapOutputMessage](#GetMapOutputMessage)，直到收到 `PoisonPill` 标记消息为止。调用 `MapOutputTrackerMaster` 的 [stop](#stop) 时会发送该标记消息。

`MessageLoop` 取出一条 `GetMapOutputMessage`，并记录如下 DEBUG 日志：

```text
Handling request to send map output locations for shuffle [shuffleId] to [hostPort]
```

然后，`MessageLoop` 按 shuffle ID 在内部注册表 [shuffleStatuses](#shuffleStatuses) 中查找 [ShuffleStatus](ShuffleStatus.md)，并使用 [BroadcastManager](#broadcastManager) 和配置属性 [spark.shuffle.mapOutput.minSizeForBroadcast](#spark.shuffle.mapOutput.minSizeForBroadcast) 生成[序列化后的 map 输出状态](ShuffleStatus.md#serializedMapStatus)，回复给 RPC 客户端。

`MessageLoop` 线程运行在 [map-output-dispatcher 线程池](#threadpool)上。

## <span id="threadpool"> map-output-dispatcher 线程池 { #map-output-dispatcher-thread-pool }

```scala
threadpool: ThreadPoolExecutor
```

`threadpool` 是一个固定大小的守护线程池，线程名前缀为 **map-output-dispatcher**。

`threadpool` 根据配置属性 [spark.shuffle.mapOutput.dispatcher.numThreads](../configuration-properties.md#spark.shuffle.mapOutput.dispatcher.numThreads) 的值确定 [MessageLoop 分发线程](#MessageLoop)的数量，这些线程处理收到的 `GetMapOutputMessage` 消息。

[创建](#creating-instance) `MapOutputTrackerMaster` 时会立即启动这些分发线程。

调用 `MapOutputTrackerMaster` 的 [stop](#stop) 时会关闭该线程池。

## <span id="epoch"><span id="getEpoch"> Epoch 编号 { #epoch-number }

`MapOutputTrackerMaster` 使用 **epoch 编号** 来……FIXME

以下情况会使用 `getEpoch`：

* 调用 `DAGScheduler` 的 [removeExecutorAndUnregisterOutputs](DAGScheduler.md#removeExecutorAndUnregisterOutputs) 时

* 创建 [TaskSetManager](TaskSetManager.md) 并为任务设置 epoch 时

## <span id="post"> GetMapOutputMessage 入队 { #enqueueing-getmapoutputmessage }

```scala
post(
  message: GetMapOutputMessage): Unit
```

`post` 只是把输入的 `GetMapOutputMessage` 加入内部队列 [mapOutputRequests](#mapOutputRequests)。

请求 `MapOutputTrackerMasterEndpoint` [处理 GetMapOutputStatuses 消息](MapOutputTrackerMasterEndpoint.md#GetMapOutputStatuses)时会使用 `post`。

## <span id="stop"> 停止 MapOutputTrackerMaster { #stopping-mapoutputtrackermaster }

```scala
stop(): Unit
```

`stop`……FIXME

`stop` 是 [MapOutputTracker](MapOutputTracker.md#stop) 抽象的一部分。

## <span id="unregisterMapOutput"> 注销 Shuffle Map 输出 { #unregistering-shuffle-map-output }

```scala
unregisterMapOutput(
  shuffleId: Int,
  mapId: Int,
  bmAddress: BlockManagerId): Unit
```

`unregisterMapOutput`……FIXME

请求 `DAGScheduler` [处理任务因拉取失败而结束的事件](DAGScheduler.md#handleTaskCompletion)时会使用 `unregisterMapOutput`。

## <span id="getPreferredLocationsForShuffle"> 计算首选位置 { #computing-preferred-locations }

```scala
getPreferredLocationsForShuffle(
  dep: ShuffleDependency[_, _, _],
  partitionId: Int): Seq[String]
```

`getPreferredLocationsForShuffle` 针对输入的 [ShuffleDependency](../rdd/ShuffleDependency.md) 和 [Partition](../rdd/Partition.md)，计算 shuffle map 输出最多的位置，即 [BlockManager](../storage/BlockManager.md)。

满足以下所有条件时，`getPreferredLocationsForShuffle` 才会计算这些位置：

* 启用了配置属性 [spark.shuffle.reduceLocality.enabled](#spark.shuffle.reduceLocality.enabled)

* 传入的 [ShuffleDependency](../rdd/ShuffleDependency.md) 所关联的 [RDD](../rdd/ShuffleDependency.md#rdd) 中的“map”分区数小于 [SHUFFLE_PREF_MAP_THRESHOLD](#SHUFFLE_PREF_MAP_THRESHOLD)

* 传入的 [ShuffleDependency](../rdd/ShuffleDependency.md) 所用的 [Partitioner](../rdd/ShuffleDependency.md#partitioner) 的“reduce”分区数小于 [SHUFFLE_PREF_REDUCE_THRESHOLD](#SHUFFLE_PREF_REDUCE_THRESHOLD)

!!! note
    `getPreferredLocationsForShuffle` 就是加了一个前置条件的 [getLocationsWithLargestOutputs](#getLocationsWithLargestOutputs)。

在内部，`getPreferredLocationsForShuffle` 检查是否启用了配置属性 [spark.shuffle.reduceLocality.enabled](#spark.shuffle.reduceLocality.enabled)，以及[传入的 `ShuffleDependency` 所关联的 RDD](../rdd/ShuffleDependency.md#rdd) 和[分区器](../rdd/ShuffleDependency.md#partitioner)的分区数是否都小于 `1000`。

!!! note
    计算首选位置时，RDD 分区数和分区器分区数的阈值都是 `1000`，且不可配置。

如果条件成立，`getPreferredLocationsForShuffle` 会以传入的 `ShuffleDependency` 所用分区器的分区数和 `0.2` 为参数，针对输入的 `ShuffleDependency` 和 `partitionId` [查找 shuffle map 输出最多的位置](#getLocationsWithLargestOutputs)，并返回这些首选 `BlockManagers` 所在的主机。

!!! note
    只有当某个位置上的 map 输出占 map 输出总量的比例至少为 `0.2` 时，该位置才会被视为 reduce 任务的首选位置。该值不可配置。

从 [ShuffledRDD](../rdd/ShuffledRDD.md#getPreferredLocations) 和 Spark SQL 的 `ShuffledRowRDD` 获取分区的首选位置时，会使用 `getPreferredLocationsForShuffle`。

### <span id="getLocationsWithLargestOutputs"> 查找 Shuffle Map 输出最多的位置 { #finding-locations-with-largest-number-of-shuffle-map-outputs }

```scala
getLocationsWithLargestOutputs(
  shuffleId: Int,
  reducerId: Int,
  numReducers: Int,
  fractionThreshold: Double): Option[Array[BlockManagerId]]
```

`getLocationsWithLargestOutputs` 返回所管理的 shuffle 数据块总大小最大的那些 BlockManager 所对应的 [BlockManagerId](../storage/BlockManagerId.md)。每个 BlockManager 管理的数据块总大小占该 shuffle 在所有 [BlockManager](../storage/BlockManager.md) 上的数据块总大小的比例必须超过传入的 `fractionThreshold`。

!!! note
    如果各 `BlockManagerId` 对应的 shuffle 数据块大小占总大小的比例都未超过传入的 `fractionThreshold`，`getLocationsWithLargestOutputs` 可能不返回任何 `BlockManagerId`。

!!! note
    输入的 `numReducers` 并未使用。

在内部，`getLocationsWithLargestOutputs` 针对输入的 `shuffleId` 查询内部缓存 [mapStatuses](#mapStatuses)。

!!! note
    内部缓存 `mapStatuses` 中的每个条目都是一个按分区 ID 索引的 [MapStatus](MapStatus.md) 数组。

    `MapStatus` 包含[以 `BlockManagerId` 表示的 `BlockManager` 信息以及 reduce 数据块的估计大小](MapStatus.md#contract)。

`getLocationsWithLargestOutputs` 遍历 `MapStatus` 数组，构建一个临时映射，将每个 [BlockManagerId](../storage/BlockManagerId.md) 映射到相应 [BlockManager](../storage/BlockManager.md) 上所有 shuffle 数据块的累计大小。

## <span id="incrementEpoch"> 递增 Epoch { #incrementing-epoch }

```scala
incrementEpoch(): Unit
```

`incrementEpoch` 递增内部的 [epoch](MapOutputTracker.md#epoch)。

`incrementEpoch` 会记录如下 DEBUG 日志：

```text
Increasing epoch to [epoch]
```

以下情况会使用 `incrementEpoch`：

* 调用 `MapOutputTrackerMaster` 的 [unregisterMapOutput](#unregisterMapOutput)、[unregisterAllMapOutput](#unregisterAllMapOutput)、[removeOutputsOnHost](#removeOutputsOnHost) 和 [removeOutputsOnExecutor](#removeOutputsOnExecutor) 时

* 请求 `DAGScheduler` [处理 `ShuffleMapStage` 中 ShuffleMapTask 的完成事件](DAGScheduler.md#handleTaskCompletion)时

## <span id="containsShuffle"> 检查 Shuffle Map 输出状态是否可用 { #checking-availability-of-shuffle-map-output-status }

```scala
containsShuffle(
  shuffleId: Int): Boolean
```

`containsShuffle` 检查输入的 `shuffleId` 是否已注册到内部缓存 [cachedSerializedStatuses](#cachedSerializedStatuses) 或 [mapStatuses](MapOutputTracker.md#mapStatuses) 中。

为 [ShuffleDependency](../rdd/ShuffleDependency.md) 调用 `DAGScheduler` 的 [createShuffleMapStage](DAGScheduler.md#createShuffleMapStage) 时会使用 `containsShuffle`。

## <span id="registerShuffle"> 注册 Shuffle { #registering-shuffle }

```scala
registerShuffle(
  shuffleId: Int,
  numMaps: Int): Unit
```

`registerShuffle` 根据给定的 shuffle ID 和分区数，把一个新的 [ShuffleStatus](ShuffleStatus.md) 注册到内部注册表 [shuffleStatuses](#shuffleStatuses) 中。

如果该 shuffle ID 已经注册过，`registerShuffle` 会抛出 `IllegalArgumentException`：

```text
Shuffle ID [shuffleId] registered twice
```

以下情况会使用 `registerShuffle`：

* 请求 `DAGScheduler` 为 [ShuffleDependency](../rdd/ShuffleDependency.md) [创建 ShuffleMapStage](DAGScheduler.md#createShuffleMapStage) 时

## <span id="registerMapOutputs"> 注册 Shuffle 的 Map 输出（可能变更 Epoch） { #registering-map-outputs-for-shuffle-possibly-with-epoch-change }

```scala
registerMapOutputs(
  shuffleId: Int,
  statuses: Array[MapStatus],
  changeEpoch: Boolean = false): Unit
```

`registerMapOutputs` 把输入的 `statuses` 作为 shuffle map 输出，以输入的 `shuffleId` 注册到内部缓存 [mapStatuses](MapOutputTracker.md#mapStatuses) 中。

如果启用了输入的 `changeEpoch`（默认不启用），`registerMapOutputs` 会[递增 epoch](#incrementEpoch)。

`DAGScheduler` 处理 [`ShuffleMapTask` 成功完成事件](DAGSchedulerEventProcessLoop.md#handleTaskCompletion-Success-ShuffleMapTask)和 [executor 丢失事件](DAGSchedulerEventProcessLoop.md#handleExecutorLost)时，会使用 `registerMapOutputs`。

## <span id="getSerializedMapOutputStatuses"> 查找序列化后的 Map 输出状态（可能会广播） { #finding-serialized-map-output-statuses-and-possibly-broadcasting-them }

```scala
getSerializedMapOutputStatuses(
  shuffleId: Int): Array[Byte]
```

`getSerializedMapOutputStatuses` 针对输入的 `shuffleId` [查找缓存的序列化后的 map 输出状态](#checkCachedStatuses)。

如果找到，`getSerializedMapOutputStatuses` 就返回缓存的序列化后的 map 输出状态。

否则，`getSerializedMapOutputStatuses` 获取 `shuffleId` 的 [shuffle 锁](#shuffleIdLocks)，然后再次[查找缓存的序列化后的 map 输出状态](#checkCachedStatuses)，因为其他线程未能更新内部缓存 [cachedSerializedStatuses](#cachedSerializedStatuses)。

如果找到，`getSerializedMapOutputStatuses` 就返回序列化后的 map 输出状态。

如果没有找到，`getSerializedMapOutputStatuses` 会[序列化本地的 `MapStatuses` 数组](MapOutputTracker.md#serializeMapStatuses)，该数组来自 [checkCachedStatuses](#checkCachedStatuses)。

`getSerializedMapOutputStatuses` 会记录如下 INFO 日志：

```text
Size of output statuses for shuffle [shuffleId] is [bytes] bytes
```

如果在此期间 [epoch](#epoch) 没有变化，`getSerializedMapOutputStatuses` 会把序列化的 map 输出状态保存到内部缓存 [cachedSerializedStatuses](#cachedSerializedStatuses) 中，同时把它的广播版本保存到内部缓存 [cachedSerializedBroadcast](#cachedSerializedBroadcast) 中。

如果在此期间 [epoch](#epoch) 发生了变化，就不会保存序列化的 map 输出状态及其广播版本，`getSerializedMapOutputStatuses` 会记录如下 INFO 日志：

```text
Epoch changed, not caching!
```

`getSerializedMapOutputStatuses` [移除该广播](#removeBroadcast)。

`getSerializedMapOutputStatuses` 返回序列化后的 map 输出状态。

[MapOutputTrackerMaster 响应 `GetMapOutputMessage` 请求](#MessageLoop)时，以及 [`DAGScheduler` 为 `ShuffleDependency` 创建 `ShuffleMapStage`](DAGScheduler.md#createShuffleMapStage) 时，会使用 `getSerializedMapOutputStatuses`。后者会从之前的作业复制 shuffle map 输出位置，以免不必要地重新生成数据。

### <span id="checkCachedStatuses"> 查找缓存的序列化后的 Map 输出状态 { #finding-cached-serialized-map-statuses }

```scala
checkCachedStatuses(): Boolean
```

`checkCachedStatuses` 是 <<getSerializedMapOutputStatuses, getSerializedMapOutputStatuses>> 使用的内部辅助方法。它负责在 <<epoch, epoch>> 与 <<cacheEpoch, cacheEpoch>> 不一致时维护相关状态，还负责设置 getSerializedMapOutputStatuses 要用到的局部变量 `statuses`、`retBytes` 和 `epochGotten`。

在内部，`checkCachedStatuses` 获取 MapOutputTracker.md#epochLock[`epochLock` 锁]，并把 <<epoch, epoch>> 与<<cacheEpoch, 缓存的 `cacheEpoch`>>进行比较。

如果 `epoch` 比 `cacheEpoch` 更新（即数值更大），`checkCachedStatuses` 会清空内部缓存 <<cachedSerializedStatuses, cachedSerializedStatuses>> 和<<clearCachedBroadcast, 缓存的广播>>，并把 `cacheEpoch` 设为 `epoch`。

`checkCachedStatuses` 获取外层 <<getSerializedMapOutputStatuses, getSerializedMapOutputStatuses>> 中 `shuffleId` 对应的序列化 map 输出状态。

如果找到序列化的 map 输出状态，`checkCachedStatuses` 会把它保存到局部变量 `retBytes` 中，并返回 `true`。

如果没有找到，日志中会出现以下 DEBUG 消息：

```
cached status not found for : [shuffleId]
```

`checkCachedStatuses` 从内部缓存 MapOutputTracker.md#mapStatuses[mapStatuses] 中获取外层 <<getSerializedMapOutputStatuses, getSerializedMapOutputStatuses>> 中 `shuffleId` 对应的 map 输出状态，如果没有找到，就使用空数组，然后将结果赋给局部变量 `statuses`。`checkCachedStatuses` 把局部变量 `epochGotten` 设为当前的 <<epoch, epoch>>，并返回 `false`。

## <span id="registerMapOutput"> 注册 Shuffle Map 输出 { #registering-shuffle-map-output }

```scala
registerMapOutput(
  shuffleId: Int,
  mapId: Int,
  status: MapStatus): Unit
```

`registerMapOutput` 按给定的 shuffle ID 查找 [ShuffleStatus](ShuffleStatus.md)，并[添加给定的 MapStatus](ShuffleStatus.md#addMapOutput)：

* 给定的 mapId 是已完成的 [ShuffleMapTask](ShuffleMapTask.md) 的 [partitionId](Task.md#partitionId)。

* 给定的 shuffleId 来自该 `ShuffleMapTask` 所属的 [ShuffleMapStage](ShuffleMapStage.md#shuffleDep)，具体是其 [ShuffleDependency](../rdd/ShuffleDependency.md) 的 [shuffleId](../rdd/ShuffleDependency.md#shuffleId)

请求 `DAGScheduler` [处理 ShuffleMapTask 完成事件](DAGScheduler.md#handleTaskCompletion)时会使用 `registerMapOutput`。

## <span id="getStatistics"> ShuffleDependency 的 Map 输出统计信息 { #map-output-statistics-for-shuffledependency }

```scala
getStatistics(
  dep: ShuffleDependency[_, _, _]): MapOutputStatistics
```

`getStatistics` 从输入的 [ShuffleDependency](../rdd/ShuffleDependency.md) 获取 [shuffle ID](../rdd/ShuffleDependency.md#shuffleId)，然后在注册表 [shuffleStatuses](#shuffleStatuses) 中查找对应的 [ShuffleStatus](ShuffleStatus.md)。

`getStatistics` 假定该 `ShuffleStatus` 一定在注册表 [shuffleStatuses](#shuffleStatuses) 中。

`getStatistics` 从该 `ShuffleStatus` 获取 `ShuffleDependency` 的 [MapStatus](ShuffleStatus.md#withMapStatuses)。

`getStatistics` 根据配置属性 [spark.shuffle.mapOutput.parallelAggregationThreshold](../configuration-properties.md#spark.shuffle.mapOutput.parallelAggregationThreshold) 决定计算统计信息时的并行度。

串行计算时，`getStatistics` 只需依次遍历各个 `MapStatus`，从中获取每个 shuffle 数据块的[大小](MapStatus.md#getSizeForBlock)。

!!! note
    `getStatistics` 从给定的 `ShuffleDependency` 获取 [Partitioner](../rdd/ShuffleDependency.md#partitioner)，再从该 Partitioner 获取[分区数](../rdd/Partitioner.md#numPartitions)。

    数据块的数量等于 `MapStatus` 的数量乘以分区数。

    因此需要根据配置属性 [spark.shuffle.mapOutput.parallelAggregationThreshold](../configuration-properties.md#spark.shuffle.mapOutput.parallelAggregationThreshold) 进行并行计算。

最后，`getStatistics` 用给定 `ShuffleDependency` 的 shuffle ID 和各分区分别累加得到的总大小创建一个 `MapOutputStatistics`。

以下情况会使用 `getStatistics`：

* 请求 `DAGScheduler` [处理 ShuffleMapStage 成功提交事件](DAGScheduler.md#handleMapStageSubmitted) 以及执行 [markMapStageJobsAsFinished](DAGScheduler.md#markMapStageJobsAsFinished) 时

## <span id="unregisterAllMapOutput"> 注销 Shuffle 阶段的所有 Map 输出 { #deregistering-all-map-outputs-of-shuffle-stage }

```scala
unregisterAllMapOutput(
  shuffleId: Int): Unit
```

`unregisterAllMapOutput`……FIXME

请求 `DAGScheduler` [处理任务因拉取失败而结束的事件](DAGScheduler.md#handleTaskCompletion)时会使用 `unregisterAllMapOutput`。

## <span id="unregisterShuffle"> 注销 Shuffle { #deregistering-shuffle }

```scala
unregisterShuffle(
  shuffleId: Int): Unit
```

`unregisterShuffle`……FIXME

`unregisterShuffle` 是 [MapOutputTracker](MapOutputTracker.md#unregisterShuffle) 抽象的一部分。

## <span id="removeOutputsOnHost"> 注销与主机关联的 Shuffle 输出 { #deregistering-shuffle-outputs-associated-with-host }

```scala
removeOutputsOnHost(
  host: String): Unit
```

`removeOutputsOnHost`……FIXME

调用 `DAGScheduler` 的 [removeExecutorAndUnregisterOutputs](DAGScheduler.md#removeExecutorAndUnregisterOutputs) 以及请求它[处理 worker 移除事件](DAGScheduler.md#handleWorkerRemoved)时，会使用 `removeOutputsOnHost`。

## <span id="removeOutputsOnExecutor"> 注销与 Executor 关联的 Shuffle 输出 { #deregistering-shuffle-outputs-associated-with-executor }

```scala
removeOutputsOnExecutor(
  execId: String): Unit
```

`removeOutputsOnExecutor`……FIXME

调用 `DAGScheduler` 的 [removeExecutorAndUnregisterOutputs](DAGScheduler.md#removeExecutorAndUnregisterOutputs) 时会使用 `removeOutputsOnExecutor`。

## <span id="getNumAvailableOutputs"> Shuffle Map 输出可用的分区数 { #number-of-partitions-with-shuffle-map-outputs-available }

```scala
getNumAvailableOutputs(
  shuffleId: Int): Int
```

`getNumAvailableOutputs`……FIXME

从 `ShuffleMapStage` 获取 [shuffle 输出可用的分区数](ShuffleMapStage.md#numAvailableOutputs)时会使用 `getNumAvailableOutputs`。

## <span id="findMissingPartitions"> 查找缺失分区 { #finding-missing-partitions }

```scala
findMissingPartitions(
  shuffleId: Int): Option[Seq[Int]]
```

`findMissingPartitions`……FIXME

从 `ShuffleMapStage` 获取[缺失分区](ShuffleMapStage.md#findMissingPartitions)时会使用 `findMissingPartitions`。

## <span id="getMapSizesByExecutorId"> 查找数据块所在的位置及各数据块的大小 { #finding-locations-with-blocks-and-sizes }

```scala
getMapSizesByExecutorId(
  shuffleId: Int,
  startPartition: Int,
  endPartition: Int): Iterator[(BlockManagerId, Seq[(BlockId, Long)])]
```

`getMapSizesByExecutorId` 是 [MapOutputTracker](MapOutputTracker.md#getMapSizesByExecutorId) 抽象的一部分。

`getMapSizesByExecutorId` 返回一个 [BlockManagerId](../storage/BlockManagerId.md) 集合，其中包含各 BlockManagerId 的数据块及其大小。

执行时，`getMapSizesByExecutorId` 会记录如下 DEBUG 日志：

```text
Fetching outputs for shuffle [id], partitions [startPartition]-[endPartition]
```

`getMapSizesByExecutorId` 针对输入的 `shuffleId` [查找 map 输出](#getStatuses)。

!!! note
    尽管方法签名中指定了分区范围，`getMapSizesByExecutorId` 仍会获取所有分区的 map 输出。

最后，`getMapSizesByExecutorId` 把以 `MapStatuses` 表示的 shuffle map 输出[转换](#convertMapStatuses)为带有数据块及其大小的 [BlockManagerId](../storage/BlockManagerId.md) 集合。

## 日志 { #logging }

为 `org.apache.spark.MapOutputTrackerMaster` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.MapOutputTrackerMaster=ALL
```

参见[日志](../spark-logging.md)。
