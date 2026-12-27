# BlockManagerMasterEndpoint { #blockmanagermasterendpoint }

!!! note "中文版补充"

    本页部分在英文原版中标为 FIXME 的说明（使用场景、用途），由中文版根据 Spark 4.2.0 源码补写。

*BlockManagerMasterEndpoint* 是用于 [BlockManagerMaster](BlockManagerMaster.md) 的 [ThreadSafeRpcEndpoint](../rpc/RpcEndpoint.md#ThreadSafeRpcEndpoint)。

BlockManagerMasterEndpoint 以名称 *BlockManagerMaster* 注册。

BlockManagerMasterEndpoint 跟踪 Spark 应用程序中各 executor 上 [BlockManager](BlockManager.md) 的状态。

## 创建实例 { #creating-instance }

创建 BlockManagerMasterEndpoint 需要以下参数：

* <span id="rpcEnv"></span> [RpcEnv](../rpc/RpcEnv.md)
* <span id="isLocal"></span> 标志，表示 BlockManagerMasterEndpoint 是以本地模式还是集群模式运行
* <span id="conf"></span> [SparkConf](../SparkConf.md)
* <span id="listenerBus"></span> [LiveListenerBus](../scheduler/LiveListenerBus.md)

创建 driver 上的 [SparkEnv](../SparkEnv.md#create) 时，会创建 BlockManagerMasterEndpoint，以便为 [BlockManager](BlockManager.md#master) 创建 [BlockManagerMaster](BlockManagerMaster.md)。

创建时，BlockManagerMasterEndpoint 会记录如下 INFO 日志：

```text
BlockManagerMasterEndpoint up
```

## <span id="receiveAndReply"></span>消息 { #messages }

作为一种 [RpcEndpoint](../rpc/RpcEndpoint.md)，BlockManagerMasterEndpoint 会处理 RPC 消息。

### BlockManagerHeartbeat { #BlockManagerHeartbeat }

```scala
BlockManagerHeartbeat(
  blockManagerId: BlockManagerId)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

在 Spark 4.2.0 中，该消息由 [BlockManagerMasterHeartbeatEndpoint](BlockManagerMasterHeartbeatEndpoint.md#BlockManagerHeartbeat) 处理。[DAGScheduler](../scheduler/DAGScheduler.md) [收到 executor 的心跳](../scheduler/DAGScheduler.md#executorHeartbeatReceived)时，会发送该消息。

### GetLocations { #GetLocations }

```scala
GetLocations(
  blockId: BlockId)
```

收到该消息时，BlockManagerMasterEndpoint 返回 `blockId` 对应的数据块的[位置](#getLocations)。

[`BlockManagerMaster` 请求单个数据块的位置](BlockManagerMaster.md)时，会发送该消息。

### GetLocationsAndStatus { #GetLocationsAndStatus }

```scala
GetLocationsAndStatus(
  blockId: BlockId)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

[BlockManager](BlockManager.md) [获取远程数据块](BlockManager.md#getRemoteBlock)时，会发送该消息。

### GetLocationsMultipleBlockIds { #GetLocationsMultipleBlockIds }

```scala
GetLocationsMultipleBlockIds(
  blockIds: Array[BlockId])
```

收到该消息时，BlockManagerMasterEndpoint 返回 [getLocationsMultipleBlockIds](#getLocationsMultipleBlockIds) 根据给定的 [BlockId](BlockId.md) 查询到的结果。

[`BlockManagerMaster` 请求多个数据块的位置](BlockManagerMaster.md)时，会发送该消息。

### GetPeers { #GetPeers }

```scala
GetPeers(
  blockManagerId: BlockManagerId)
```

收到该消息时，BlockManagerMasterEndpoint 返回 `blockManagerId` 对应的 BlockManager 的[对等节点](#getPeers)。

[BlockManager](BlockManager.md) 的 *对等节点* 是集群中的其他 BlockManager，不包括 driver 的 BlockManager。通过对等节点，可以了解 Spark 应用程序中有哪些可用的 executor。

[`BlockManagerMaster` 请求某个 `BlockManager` 的对等节点](BlockManagerMaster.md)时，会发送该消息。

### GetExecutorEndpointRef { #GetExecutorEndpointRef }

```scala
GetExecutorEndpointRef(
  executorId: String)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

`SparkContext` 获取某个 executor（不包括 driver）的线程转储（`getExecutorThreadDump`）或堆直方图（`getExecutorHeapHistogram`）时，会发送该消息。

### GetMemoryStatus { #GetMemoryStatus }

```scala
GetMemoryStatus
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息：

* 调用 `SparkContext` 的 `getExecutorMemoryStatus` 时
* Spark Streaming 的 `ReceiverTracker` 获取 executor 列表时（非 local 模式）

### GetStorageStatus { #GetStorageStatus }

```scala
GetStorageStatus
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

[BlockManagerSource](BlockManagerSource.md) 报告存储相关的指标时，会发送该消息。

### GetBlockStatus { #GetBlockStatus }

```scala
GetBlockStatus(
  blockId: BlockId,
  askSlaves: Boolean = true)
```

收到该消息时，会调用 BlockManagerMasterEndpoint 的 blockStatus。

该消息由 `BlockManagerMaster` 的 `getBlockStatus` 发送，仅用于测试。

### GetMatchingBlockIds { #GetMatchingBlockIds }

```scala
GetMatchingBlockIds(
  filter: BlockId => Boolean,
  askSlaves: Boolean = true)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

查询（`PythonWorkerLogsExec`）或清理（`cleanupPythonWorkerLogs`）某个会话的 Python worker 日志，需要找出相应的数据块时，会发送该消息。

### HasCachedBlocks { #HasCachedBlocks }

```scala
HasCachedBlocks(
  executorId: String)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

在 Spark 4.2.0 中，该消息已不存在。

### RegisterBlockManager { #RegisterBlockManager }

```scala
RegisterBlockManager(
  blockManagerId: BlockManagerId,
  maxOnHeapMemSize: Long,
  maxOffHeapMemSize: Long,
  sender: RpcEndpointRef)
```

收到该消息时，会请求 BlockManagerMasterEndpoint 根据给定的 [BlockManagerId](BlockManagerId.md) [注册该 BlockManager](#register)。

请求 BlockManagerMaster [注册 BlockManager](BlockManagerMaster.md#registerBlockManager) 时，会发送该消息

### RemoveRdd { #RemoveRdd }

```scala
RemoveRdd(
  rddId: Int)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

`SparkContext` 取消 RDD 的持久化（`unpersistRDD`）时，会发送该消息。

### RemoveShuffle { #RemoveShuffle }

```scala
RemoveShuffle(
  shuffleId: Int)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息（通过 `LocalDiskShuffleDriverComponents`）：

* [ContextCleaner](../core/ContextCleaner.md) [清理 shuffle](../core/ContextCleaner.md#doCleanupShuffle) 时
* SQL 查询执行结束，且 shuffle 清理模式为 `RemoveShuffleFiles` 时（`SQLExecution`）

### RemoveBroadcast { #RemoveBroadcast }

```scala
RemoveBroadcast(
  broadcastId: Long,
  removeFromDriver: Boolean = true)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息：

* [取消广播变量的持久化或销毁广播变量](../broadcast-variables/TorrentBroadcast.md#unpersist)时
* [ContextCleaner](../core/ContextCleaner.md) 清理广播变量时（`doCleanupBroadcast`）

### RemoveBlock { #RemoveBlock }

```scala
RemoveBlock(
  blockId: BlockId)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息：

* [TaskResultGetter](../scheduler/TaskResultGetter.md) [处理成功的任务](../scheduler/TaskResultGetter.md#enqueueSuccessfulTask)，且任务结果是间接结果（`IndirectTaskResult`）时：结果过大而放弃，或已成功拉取
* 移除 `BlockRDD` 的数据块时（Spark Streaming）
* 清理某个会话的 Python worker 日志时（`cleanupPythonWorkerLogs`）
* Python 流式数据源清理预取的数据时（`PythonStreamingInputPartition.dropCache`）

### RemoveExecutor { #RemoveExecutor }

```scala
RemoveExecutor(
  execId: String)
```

收到该消息时，BlockManagerMasterEndpoint [移除 executor `execId`](#removeExecutor)，并发回响应 `true`。

[`BlockManagerMaster` 移除 executor](BlockManagerMaster.md) 时，会发送该消息。

### StopBlockManagerMaster { #StopBlockManagerMaster }

```scala
StopBlockManagerMaster
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

在 driver 上停止 [SparkEnv](../SparkEnv.md) 时，会发送该消息。

### UpdateBlockInfo { #UpdateBlockInfo }

```scala
UpdateBlockInfo(
  blockManagerId: BlockManagerId,
  blockId: BlockId,
  storageLevel: StorageLevel,
  memSize: Long,
  diskSize: Long)
```

收到该消息时，BlockManagerMasterEndpoint……FIXME

请求 BlockManagerMaster [处理来自 executor 上的 BlockManager 的数据块状态更新](BlockManagerMaster.md)时，会发送该消息。

## 内部方法 storageStatus { #storageStatus }

```scala
storageStatus: Array[StorageStatus]
```

storageStatus……FIXME

请求 BlockManagerMasterEndpoint 处理 [GetStorageStatus](#GetStorageStatus) 消息时，会使用 storageStatus。

## 内部方法 getLocationsMultipleBlockIds { #getLocationsMultipleBlockIds }

```scala
getLocationsMultipleBlockIds(
  blockIds: Array[BlockId]): IndexedSeq[Seq[BlockManagerId]]
```

getLocationsMultipleBlockIds……FIXME

请求 BlockManagerMasterEndpoint 处理 [GetLocationsMultipleBlockIds](#GetLocationsMultipleBlockIds) 消息时，会使用 getLocationsMultipleBlockIds。

## 内部方法 removeShuffle { #removeShuffle }

```scala
removeShuffle(
  shuffleId: Int): Future[Seq[Boolean]]
```

removeShuffle……FIXME

请求 BlockManagerMasterEndpoint 处理 [RemoveShuffle](#RemoveShuffle) 消息时，会使用 removeShuffle。

## 内部方法 getPeers { #getPeers }

```scala
getPeers(
  blockManagerId: BlockManagerId): Seq[BlockManagerId]
```

getPeers 借助内部注册表 [blockManagerInfo](#blockManagerInfo) 找出所有已注册的 `BlockManagers`，并检查输入的 `blockManagerId` 是否在其中。

如果输入的 `blockManagerId` 已注册，getPeers 返回所有已注册的 `BlockManagers`，但不包括 driver 上的 BlockManager 和 `blockManagerId` 对应的 BlockManager。

否则，getPeers 不返回任何 `BlockManagers`。

!!! note

    [BlockManager](BlockManager.md) 的 *对等节点* 是集群中的其他 BlockManager，不包括 driver 的 BlockManager。通过对等节点，可以了解 Spark 应用程序中有哪些可用的 executor。

请求 BlockManagerMasterEndpoint 处理 [GetPeers](#GetPeers) 消息时，会使用 getPeers。

## 内部方法 register { #register }

```scala
register(
  idWithoutTopologyInfo: BlockManagerId,
  maxOnHeapMemSize: Long,
  maxOffHeapMemSize: Long,
  slaveEndpoint: RpcEndpointRef): BlockManagerId
```

register 根据给定的 [BlockManagerId](BlockManagerId.md)，在注册表 [blockManagerIdByExecutor](#blockManagerIdByExecutor) 和 [blockManagerInfo](#blockManagerInfo) 中注册 [BlockManager](BlockManager.md)，并向 [LiveListenerBus](#listenerBus) 发布 SparkListenerBlockManagerAdded 消息。

!!! note

    输入参数 `maxMemSize` 是 [`BlockManager` 上可用于存储的堆内和堆外内存总量](BlockManager.md#maxMemory)。

!!! note

    每个 executor 只能注册一次 `BlockManager`。executor 由内部注册表 [blockManagerIdByExecutor](#blockManagerIdByExecutor) 中的 `BlockManagerId.executorId` 标识。

如果之前已为该 executor 注册过另一个 `BlockManager`，会记录如下 ERROR 日志：

```text
Got two different block manager registrations on same executor - will replace old one [oldId] with new one [id]
```

然后[移除该 executor](#removeExecutor)。

register 会记录如下 INFO 日志：

```text
Registering block manager [hostPort] with [bytes] RAM, [id]
```

该 `BlockManager` 会被记录到以下内部注册表中：

* [blockManagerIdByExecutor](#blockManagerIdByExecutor)
* [blockManagerInfo](#blockManagerInfo)

最后，register 调用 [LiveListenerBus](#listenerBus) 的 [post](../scheduler/LiveListenerBus.md#post)，发布 [SparkListenerBlockManagerAdded](../SparkListener.md) 消息。

请求 BlockManagerMasterEndpoint 处理 [RegisterBlockManager](#RegisterBlockManager) 消息时，会使用 register。

## 内部方法 removeExecutor { #removeExecutor }

```scala
removeExecutor(
  execId: String): Unit
```

removeExecutor 会记录如下 INFO 日志：

```text
Trying to remove executor [execId] from BlockManagerMaster.
```

如果 executor `execId` 已在内部注册表 [blockManagerIdByExecutor](#blockManagerIdByExecutor) 中注册，removeExecutor 会[移除对应的 `BlockManager`](#removeBlockManager)。

请求 BlockManagerMasterEndpoint 处理 [RemoveExecutor](#RemoveExecutor) 或 [RegisterBlockManager](#RegisterBlockManager) 消息时，会使用 removeExecutor。

## 内部方法 removeBlockManager { #removeBlockManager }

```scala
removeBlockManager(
  blockManagerId: BlockManagerId): Unit
```

removeBlockManager 查找 `blockManagerId`，并从以下内部注册表中移除对应的 BlockManager 所在的 executor：

* [blockManagerIdByExecutor](#blockManagerIdByExecutor)
* [blockManagerInfo](#blockManagerInfo)

然后，它遍历该 `BlockManager` 的所有数据块，从注册表 `blockLocations` 中每个数据块对应的位置集合里移除该 executor。

向 [listenerBus](../SparkContext.md) 发布 [SparkListenerBlockManagerRemoved(System.currentTimeMillis(), blockManagerId)](../SparkListener.md)。

然后会记录如下 INFO 日志：

```text
Removing block manager [blockManagerId]
```

为处理 [RemoveExecutor](#RemoveExecutor) 或 [RegisterBlockManager](#RegisterBlockManager) 消息而调用 BlockManagerMasterEndpoint 的 [removeExecutor](#removeExecutor) 时，会使用 removeBlockManager。

## 内部方法 getLocations { #getLocations }

```scala
getLocations(
  blockId: BlockId): Seq[BlockManagerId]
```

getLocations 在内部注册表 `blockLocations` 中查找给定的 [BlockId](BlockId.md)，返回其位置（`BlockManagerId` 集合）或空集合。

请求 BlockManagerMasterEndpoint 处理 [GetLocations](#GetLocations) 和 [GetLocationsMultipleBlockIds](#GetLocationsMultipleBlockIds) 消息时，会使用 getLocations。

## 日志 { #logging }

为 `org.apache.spark.storage.BlockManagerMasterEndpoint` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```
log4j.logger.org.apache.spark.storage.BlockManagerMasterEndpoint=ALL
```

参见[日志](../spark-logging.md)。

## 内部属性 { #internal-properties }

### 查找表 blockManagerIdByExecutor { #blockManagerIdByExecutor }

```scala
blockManagerIdByExecutor: Map[String, BlockManagerId]
```

以 executor ID 为键、[BlockManagerId](BlockManagerId.md) 为值的查找表

请求 BlockManagerMasterEndpoint 处理 [RegisterBlockManager](#RegisterBlockManager) 消息（并[注册新的 BlockManager](#register)）时，会添加新的 executor。

请求 BlockManagerMasterEndpoint 处理 [RemoveExecutor](#RemoveExecutor) 和 [RegisterBlockManager](#RegisterBlockManager) 消息时，会通过 [removeBlockManager](#removeBlockManager) 移除 executor

请求 BlockManagerMasterEndpoint 处理 [HasCachedBlocks](#HasCachedBlocks) 消息，或调用其 [removeExecutor](#removeExecutor)、[register](#register) 和 getExecutorEndpointRef 时，会使用该查找表。

### 查找表 blockManagerInfo { #blockManagerInfo }

```scala
blockManagerIdByExecutor: Map[String, BlockManagerId]
```

以 [BlockManagerId](BlockManagerId.md) 为键、[BlockManagerInfo](BlockManagerInfo.md) 为值的查找表

请求 BlockManagerMasterEndpoint 处理 [RegisterBlockManager](#RegisterBlockManager) 消息（并[注册新的 BlockManager](#register)）时，会添加新的 BlockManagerInfo。

为处理 [RemoveExecutor](#RemoveExecutor) 和 [RegisterBlockManager](#RegisterBlockManager) 消息而请求 BlockManagerMasterEndpoint [移除 BlockManager](#removeBlockManager) 时，会移除对应的 BlockManagerInfo。

### blockLocations { #blockLocations }

```scala
blockLocations: Map[BlockId, Set[BlockManagerId]]
```

[BlockId](BlockId.md) 及其位置（`BlockManagerId`）的集合。

`removeRdd` 使用该集合移除某个 RDD 的数据块，removeBlockManager 使用该集合在移除 BlockManager 后移除其数据块。`removeBlockFromWorkers`、`updateBlockInfo` 和 [getLocations](#getLocations) 也会使用该集合。
