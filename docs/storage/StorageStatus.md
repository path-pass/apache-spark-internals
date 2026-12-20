== [[StorageStatus]] StorageStatus

`StorageStatus` 是一个开发者 API，Spark 用它在各服务之间传递有关 Spark 应用程序中已注册 storage:BlockManager.md[BlockManager] 的信息，信息量以“刚好够用”为限。这些信息主要供 spark-webui.md[Web UI] 或 SparkListener.md[] 等用于监控。

[NOTE]
====
有两种方式可以访问 Spark 应用程序中所有已知 `BlockManagers` 的 `StorageStatus`：

* SparkContext.md#getExecutorStorageStatus[SparkContext.getExecutorStorageStatus]

* 作为 SparkListener.md[]，拦截 SparkListener.md#onBlockManagerAdded[onBlockManagerAdded] 和 SparkListener.md#onBlockManagerRemoved[onBlockManagerRemoved] 事件 { #being-a-sparklistenermd-and-intercepting-sparklistenermdonblockmanageraddedonblockmanageradded-and-sparklistenermdonblockmanagerremovedonblockmanagerremoved-events }
====

以下情况会<<creating-instance, 创建>> `StorageStatus`：

* storage:BlockManagerMasterEndpoint.md#storageStatus[从 `BlockManagerMasterEndpoint` 获取] Spark 应用程序中每个 storage:BlockManager.md[BlockManager] 的存储状态时

[[internal-registries]]
.StorageStatus 的内部注册表和计数器
[cols="1,2",options="header",width="100%"]
|===
| 名称
| 说明

| [[_nonRddBlocks]] `_nonRddBlocks`
| 以 `BlockId` 为键的 `BlockIds` 查找表。

以下情况会使用……FIXME

| [[_rddBlocks]] `_rddBlocks`
| 以 RDD ID 为键的查找表，记录 `BlockIds` 及其对应的 `BlockStatus`。

以下情况会使用……FIXME
|===

=== [[updateStorageInfo]] 内部方法 `updateStorageInfo`

[source, scala]
----
updateStorageInfo(
  blockId: BlockId,
  newBlockStatus: BlockStatus): Unit
----

`updateStorageInfo`……FIXME

NOTE: 以下情况会使用 `updateStorageInfo`……FIXME

=== [[creating-instance]] 创建 StorageStatus 实例

创建 `StorageStatus` 需要以下参数：

* [[blockManagerId]] storage:BlockManagerId.md[]
* [[maxMem]] 最大内存，即 storage:BlockManager.md#maxMemory[`BlockManager` 上可用于存储的堆内和堆外内存总量]

`StorageStatus` 会初始化<<internal-registries, 内部注册表和计数器>>。

=== [[rddBlocksById]] 获取 RDD 的数据块：`rddBlocksById` 方法

[source, scala]
----
rddBlocksById(rddId: Int): Map[BlockId, BlockStatus]
----

`rddBlocksById` 返回属于 ID 为 `rddId` 的 RDD 的数据块，即各个 `BlockId` 及其状态 `BlockStatus`。

=== [[removeBlock]] 从内部注册表中移除数据块：内部方法 `removeBlock`

[source, scala]
----
removeBlock(blockId: BlockId): Option[BlockStatus]
----

`removeBlock` 从注册表 <<_rddBlocks, _rddBlocks>> 中移除 `blockId` 并返回它。

在内部，`removeBlock` 将 `blockId` 对应的<<updateStorageInfo, 数据块状态更新>>为空，表示该数据块已移除。

`removeBlock` 根据 storage:BlockId.md[] 是否为 `RDDBlockId`，采取不同的处理方式。

对于 `RDDBlockId`，`removeBlock` 在 <<_rddBlocks, _rddBlocks>> 中找到该 RDD 并移除 `blockId`。如果该 RDD 已没有注册的数据块，`removeBlock` 会把这个 RDD 从 <<_rddBlocks, _rddBlocks>> 中彻底移除。

对于非 ``RDDBlockId``，`removeBlock` 从注册表 <<_nonRddBlocks, _nonRddBlocks>> 中移除 `blockId`。

=== [[addBlock]] 注册数据块状态：`addBlock` 方法

[source, scala]
----
addBlock(
  blockId: BlockId,
  blockStatus: BlockStatus): Unit
----

`addBlock`……FIXME

NOTE: 以下情况会使用 `addBlock`……FIXME

=== [[getBlock]] `getBlock` 方法

[source, scala]
----
getBlock(blockId: BlockId): Option[BlockStatus]
----

`getBlock`……FIXME

NOTE: 以下情况会使用 `getBlock`……FIXME
