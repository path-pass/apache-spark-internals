# BlockManagerMasterEndpoint { #blockmanagermasterendpoint }

*BlockManagerMasterEndpoint* 是用于 storage:BlockManagerMaster.md[BlockManagerMaster] 的 rpc:RpcEndpoint.md#ThreadSafeRpcEndpoint[ThreadSafeRpcEndpoint]。

BlockManagerMasterEndpoint 以名称 *BlockManagerMaster* 注册。

BlockManagerMasterEndpoint 跟踪 Spark 应用程序中各 executor 上 storage:BlockManager.md[BlockManager] 的状态。

== [[creating-instance]] 创建实例

创建 BlockManagerMasterEndpoint 需要以下参数：

* [[rpcEnv]] rpc:RpcEnv.md[]
* [[isLocal]] 标志，表示 BlockManagerMasterEndpoint 是以本地模式还是集群模式运行
* [[conf]] SparkConf.md[]
* [[listenerBus]] scheduler:LiveListenerBus.md[]

创建 driver 上的 core:SparkEnv.md#create[SparkEnv] 时，会创建 BlockManagerMasterEndpoint，以便为 storage:BlockManager.md#master[BlockManager] 创建 storage:BlockManagerMaster.md[]。

创建时，BlockManagerMasterEndpoint 会记录如下 INFO 日志：

[source,plaintext]
----
BlockManagerMasterEndpoint up
----

== [[messages]][[receiveAndReply]] 消息

作为一种 rpc:RpcEndpoint.md[]，BlockManagerMasterEndpoint 会处理 RPC 消息。

=== [[BlockManagerHeartbeat]] BlockManagerHeartbeat

[source, scala]
----
BlockManagerHeartbeat(
  blockManagerId: BlockManagerId)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[GetLocations]] GetLocations

[source, scala]
----
GetLocations(
  blockId: BlockId)
----

收到该消息时，BlockManagerMasterEndpoint 返回 `blockId` 对应的数据块的<<getLocations, 位置>>。

BlockManagerMaster.md#getLocations-block[`BlockManagerMaster` 请求单个数据块的位置]时，会发送该消息。

=== [[GetLocationsAndStatus]] GetLocationsAndStatus

[source, scala]
----
GetLocationsAndStatus(
  blockId: BlockId)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[GetLocationsMultipleBlockIds]] GetLocationsMultipleBlockIds

[source, scala]
----
GetLocationsMultipleBlockIds(
  blockIds: Array[BlockId])
----

收到该消息时，BlockManagerMasterEndpoint 返回 <<getLocationsMultipleBlockIds, getLocationsMultipleBlockIds>> 根据给定的 storage:BlockId.md[] 查询到的结果。

BlockManagerMaster.md#getLocations[`BlockManagerMaster` 请求多个数据块的位置]时，会发送该消息。

=== [[GetPeers]] GetPeers

[source, scala]
----
GetPeers(
  blockManagerId: BlockManagerId)
----

收到该消息时，BlockManagerMasterEndpoint 返回 `blockManagerId` 对应的 BlockManager 的<<getPeers, 对等节点>>。

storage:BlockManager.md[BlockManager] 的 *对等节点* 是集群中的其他 BlockManager，不包括 driver 的 BlockManager。通过对等节点，可以了解 Spark 应用程序中有哪些可用的 executor。

BlockManagerMaster.md#getPeers[`BlockManagerMaster` 请求某个 `BlockManager` 的对等节点]时，会发送该消息。

=== [[GetExecutorEndpointRef]] GetExecutorEndpointRef

[source, scala]
----
GetExecutorEndpointRef(
  executorId: String)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[GetMemoryStatus]] GetMemoryStatus

[source, scala]
----
GetMemoryStatus
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[GetStorageStatus]] GetStorageStatus

[source, scala]
----
GetStorageStatus
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[GetBlockStatus]] GetBlockStatus

[source, scala]
----
GetBlockStatus(
  blockId: BlockId,
  askSlaves: Boolean = true)
----

收到该消息时，会调用 BlockManagerMasterEndpoint 的 <<blockStatus, blockStatus>>。

以下情况会发送该消息……FIXME

=== [[GetMatchingBlockIds]] GetMatchingBlockIds

[source, scala]
----
GetMatchingBlockIds(
  filter: BlockId => Boolean,
  askSlaves: Boolean = true)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[HasCachedBlocks]] HasCachedBlocks

[source, scala]
----
HasCachedBlocks(
  executorId: String)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[RegisterBlockManager]] RegisterBlockManager

[source,scala]
----
RegisterBlockManager(
  blockManagerId: BlockManagerId,
  maxOnHeapMemSize: Long,
  maxOffHeapMemSize: Long,
  sender: RpcEndpointRef)
----

收到该消息时，会请求 BlockManagerMasterEndpoint 根据给定的 storage:BlockManagerId.md[] <<register, 注册该 BlockManager>>。

请求 BlockManagerMaster storage:BlockManagerMaster.md#registerBlockManager[注册 BlockManager]时，会发送该消息

=== [[RemoveRdd]] RemoveRdd

[source, scala]
----
RemoveRdd(
  rddId: Int)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[RemoveShuffle]] RemoveShuffle

[source, scala]
----
RemoveShuffle(
  shuffleId: Int)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[RemoveBroadcast]] RemoveBroadcast

[source, scala]
----
RemoveBroadcast(
  broadcastId: Long,
  removeFromDriver: Boolean = true)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[RemoveBlock]] RemoveBlock

[source, scala]
----
RemoveBlock(
  blockId: BlockId)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[RemoveExecutor]] RemoveExecutor

[source, scala]
----
RemoveExecutor(
  execId: String)
----

收到该消息时，BlockManagerMasterEndpoint <<removeExecutor, 移除 executor `execId`>>，并发回响应 `true`。

BlockManagerMaster.md#removeExecutor[`BlockManagerMaster` 移除 executor]时，会发送该消息。

=== [[StopBlockManagerMaster]] StopBlockManagerMaster

[source, scala]
----
StopBlockManagerMaster
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[UpdateBlockInfo]] UpdateBlockInfo

[source, scala]
----
UpdateBlockInfo(
  blockManagerId: BlockManagerId,
  blockId: BlockId,
  storageLevel: StorageLevel,
  memSize: Long,
  diskSize: Long)
----

收到该消息时，BlockManagerMasterEndpoint……FIXME

请求 BlockManagerMaster storage:BlockManagerMaster.md#updateBlockInfo[处理来自 executor 上的 BlockManager 的数据块状态更新]时，会发送该消息。

== [[storageStatus]] 内部方法 storageStatus

[source,scala]
----
storageStatus: Array[StorageStatus]
----

storageStatus……FIXME

请求 BlockManagerMasterEndpoint 处理 <<GetStorageStatus, GetStorageStatus>> 消息时，会使用 storageStatus。

== [[getLocationsMultipleBlockIds]] 内部方法 getLocationsMultipleBlockIds

[source,scala]
----
getLocationsMultipleBlockIds(
  blockIds: Array[BlockId]): IndexedSeq[Seq[BlockManagerId]]
----

getLocationsMultipleBlockIds……FIXME

请求 BlockManagerMasterEndpoint 处理 <<GetLocationsMultipleBlockIds, GetLocationsMultipleBlockIds>> 消息时，会使用 getLocationsMultipleBlockIds。

== [[removeShuffle]] 内部方法 removeShuffle

[source,scala]
----
removeShuffle(
  shuffleId: Int): Future[Seq[Boolean]]
----

removeShuffle……FIXME

请求 BlockManagerMasterEndpoint 处理 <<RemoveShuffle, RemoveShuffle>> 消息时，会使用 removeShuffle。

== [[getPeers]] 内部方法 getPeers

[source, scala]
----
getPeers(
  blockManagerId: BlockManagerId): Seq[BlockManagerId]
----

getPeers 借助内部注册表 <<blockManagerInfo, blockManagerInfo>> 找出所有已注册的 `BlockManagers`，并检查输入的 `blockManagerId` 是否在其中。

如果输入的 `blockManagerId` 已注册，getPeers 返回所有已注册的 `BlockManagers`，但不包括 driver 上的 BlockManager 和 `blockManagerId` 对应的 BlockManager。

否则，getPeers 不返回任何 `BlockManagers`。

NOTE: storage:BlockManager.md[BlockManager] 的 *对等节点* 是集群中的其他 BlockManager，不包括 driver 的 BlockManager。通过对等节点，可以了解 Spark 应用程序中有哪些可用的 executor。

请求 BlockManagerMasterEndpoint 处理 <<GetPeers, GetPeers>> 消息时，会使用 getPeers。

== [[register]] 内部方法 register

[source, scala]
----
register(
  idWithoutTopologyInfo: BlockManagerId,
  maxOnHeapMemSize: Long,
  maxOffHeapMemSize: Long,
  slaveEndpoint: RpcEndpointRef): BlockManagerId
----

register 根据给定的 storage:BlockManagerId.md[]，在注册表 <<blockManagerIdByExecutor, blockManagerIdByExecutor>> 和 <<blockManagerInfo, blockManagerInfo>> 中注册 storage:BlockManager.md[]，并向 <<listenerBus, LiveListenerBus>> 发布 SparkListenerBlockManagerAdded 消息。

NOTE: 输入参数 `maxMemSize` 是 storage:BlockManager.md#maxMemory[`BlockManager` 上可用于存储的堆内和堆外内存总量]。

NOTE: 每个 executor 只能注册一次 `BlockManager`。executor 由内部注册表 <<blockManagerIdByExecutor, blockManagerIdByExecutor>> 中的 `BlockManagerId.executorId` 标识。

如果之前已为该 executor 注册过另一个 `BlockManager`，会记录如下 ERROR 日志：

[source,plaintext]
----
Got two different block manager registrations on same executor - will replace old one [oldId] with new one [id]
----

然后<<removeExecutor, 移除该 executor>>。

register 会记录如下 INFO 日志：

[source,plaintext]
----
Registering block manager [hostPort] with [bytes] RAM, [id]
----

该 `BlockManager` 会被记录到以下内部注册表中：

* <<blockManagerIdByExecutor, blockManagerIdByExecutor>>
* <<blockManagerInfo, blockManagerInfo>>

最后，register 调用 <<listenerBus, LiveListenerBus>> 的 scheduler:LiveListenerBus.md#post[post]，发布 SparkListener.md#SparkListenerBlockManagerAdded[SparkListenerBlockManagerAdded] 消息。

请求 BlockManagerMasterEndpoint 处理 <<RegisterBlockManager, RegisterBlockManager>> 消息时，会使用 register。

== [[removeExecutor]] 内部方法 removeExecutor

[source, scala]
----
removeExecutor(
  execId: String): Unit
----

removeExecutor 会记录如下 INFO 日志：

[source,plaintext]
----
Trying to remove executor [execId] from BlockManagerMaster.
----

如果 executor `execId` 已在内部注册表 <<blockManagerIdByExecutor, blockManagerIdByExecutor>> 中注册，removeExecutor 会<<removeBlockManager, 移除对应的 `BlockManager`>>。

请求 BlockManagerMasterEndpoint 处理 <<RemoveExecutor, RemoveExecutor>> 或 <<RegisterBlockManager, RegisterBlockManager>> 消息时，会使用 removeExecutor。

== [[removeBlockManager]] 内部方法 removeBlockManager

[source, scala]
----
removeBlockManager(
  blockManagerId: BlockManagerId): Unit
----

removeBlockManager 查找 `blockManagerId`，并从以下内部注册表中移除对应的 BlockManager 所在的 executor：

* <<blockManagerIdByExecutor, blockManagerIdByExecutor>>
* <<blockManagerInfo, blockManagerInfo>>

然后，它遍历该 `BlockManager` 的所有数据块，从注册表 `blockLocations` 中每个数据块对应的位置集合里移除该 executor。

向 SparkContext.md#listenerBus[listenerBus] 发布 SparkListener.md#SparkListenerBlockManagerRemoved[SparkListenerBlockManagerRemoved(System.currentTimeMillis(), blockManagerId)]。

然后会记录如下 INFO 日志：

[source,plaintext]
----
Removing block manager [blockManagerId]
----

为处理 <<RemoveExecutor, RemoveExecutor>> 或 <<RegisterBlockManager, RegisterBlockManager>> 消息而调用 BlockManagerMasterEndpoint 的 <<removeExecutor, removeExecutor>> 时，会使用 removeBlockManager。

== [[getLocations]] 内部方法 getLocations

[source, scala]
----
getLocations(
  blockId: BlockId): Seq[BlockManagerId]
----

getLocations 在内部注册表 `blockLocations` 中查找给定的 storage:BlockId.md[]，返回其位置（`BlockManagerId` 集合）或空集合。

请求 BlockManagerMasterEndpoint 处理 <<GetLocations, GetLocations>> 和 <<GetLocationsMultipleBlockIds, GetLocationsMultipleBlockIds>> 消息时，会使用 getLocations。

== [[logging]] 日志

为 `org.apache.spark.storage.BlockManagerMasterEndpoint` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

[source]
----
log4j.logger.org.apache.spark.storage.BlockManagerMasterEndpoint=ALL
----

参见 spark-logging.md[日志]。

== [[internal-properties]] 内部属性

=== [[blockManagerIdByExecutor]] 查找表 blockManagerIdByExecutor

[source,scala]
----
blockManagerIdByExecutor: Map[String, BlockManagerId]
----

以 executor ID 为键、storage:BlockManagerId.md[] 为值的查找表

请求 BlockManagerMasterEndpoint 处理 <<RegisterBlockManager, RegisterBlockManager>> 消息（并<<register, 注册新的 BlockManager>>）时，会添加新的 executor。

请求 BlockManagerMasterEndpoint 处理 <<RemoveExecutor, RemoveExecutor>> 和 <<RegisterBlockManager, RegisterBlockManager>> 消息时，会通过 <<removeBlockManager, removeBlockManager>> 移除 executor

请求 BlockManagerMasterEndpoint 处理 <<HasCachedBlocks, HasCachedBlocks>> 消息，或调用其 <<removeExecutor, removeExecutor>>、<<register, register>> 和 <<getExecutorEndpointRef, getExecutorEndpointRef>> 时，会使用该查找表。

=== [[blockManagerInfo]] 查找表 blockManagerInfo

[source,scala]
----
blockManagerIdByExecutor: Map[String, BlockManagerId]
----

以 storage:BlockManagerId.md[] 为键、storage:BlockManagerInfo.md[] 为值的查找表

请求 BlockManagerMasterEndpoint 处理 <<RegisterBlockManager, RegisterBlockManager>> 消息（并<<register, 注册新的 BlockManager>>）时，会添加新的 BlockManagerInfo。

为处理 <<RemoveExecutor, RemoveExecutor>> 和 <<RegisterBlockManager, RegisterBlockManager>> 消息而请求 BlockManagerMasterEndpoint <<removeBlockManager, 移除 BlockManager>> 时，会移除对应的 BlockManagerInfo。

=== [[blockLocations]] blockLocations

[source,scala]
----
blockLocations: Map[BlockId, Set[BlockManagerId]]
----

storage:BlockId.md[] 及其位置（`BlockManagerId`）的集合。

`removeRdd` 使用该集合移除某个 RDD 的数据块，removeBlockManager 使用该集合在移除 BlockManager 后移除其数据块。`removeBlockFromWorkers`、`updateBlockInfo` 和 <<getLocations, getLocations>> 也会使用该集合。
