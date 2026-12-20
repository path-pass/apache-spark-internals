# BlockId { #blockid }

`BlockId` 是[数据块标识符](#implementations)的[抽象](#contract)，这些标识符基于唯一的[名称](#name)。

## 契约 { #contract }

### <span id="toString"> 名称 { #name }

```scala
name: String
```

该 `Block` 的全局唯一标识符

以下情况会使用：

* 调用 `BlockManager` 的 [putBlockDataAsStream](BlockManager.md#putBlockDataAsStream) 和 [readDiskBlockFromSameHostExecutor](BlockManager.md#readDiskBlockFromSameHostExecutor) 时
* 调用 `UpdateBlockInfo` 的 [writeExternal](BlockManagerMasterEndpoint.md#UpdateBlockInfo) 时
* 调用 `DiskBlockManager` 的 [getFile](DiskBlockManager.md#getFile) 和 [containsBlock](DiskBlockManager.md#containsBlock) 时
* 调用 `DiskStore` 的 [getBytes](DiskStore.md#getBytes)、[remove](DiskStore.md#remove)、[moveFileToBlock](DiskStore.md#moveFileToBlock)、[contains](DiskStore.md#contains) 时

## 实现 { #implementations }

??? note "密封抽象类"
    `BlockId` 是 Scala 的 **密封抽象类**，即它的所有实现都位于同一个编译单元，也就是同一个文件中。

    详见 [Scala Language Specification]({{ scala.spec }}/05-classes-and-objects.html#sealed)。

### BroadcastBlockId { #BroadcastBlockId }

用于[广播变量](../broadcast-variables/index.md)数据块的 `BlockId`：

* 标识符 `broadcastId`
* 可选的 `field` 名称（默认值：`empty`）

[名称](#name)使用前缀 **broadcast_**

以下情况会使用：

* [创建](../broadcast-variables/TorrentBroadcast.md#broadcastId) `TorrentBroadcast`、请求它[把广播变量及其数据块存入本地 BlockManager](../broadcast-variables/TorrentBroadcast.md#writeBlocks)以及[读取数据块](../broadcast-variables/TorrentBroadcast.md#readBlocks)时
* 请求 `BlockManager` [移除某个广播变量的所有数据块](BlockManager.md#removeBroadcast)时
* 调用 `SerializerManager` 的 [shouldCompress](../serializer/SerializerManager.md#shouldCompress) 时
* 调用 `AppStatusListener` 的 [onBlockUpdated](../status/AppStatusListener.md#onBlockUpdated) 时

### CacheId { #CacheId }

用于……FIXME 的 `BlockId`

### PythonStreamBlockId { #PythonStreamBlockId }

用于……FIXME 的 `BlockId`

### RDDBlockId { #RDDBlockId }

用于 [RDD](../rdd/RDD.md) 分区的 `BlockId`：

* 标识符 `rddId`
* 标识符 `splitIndex`

[名称](#name)使用前缀 **rdd_**

以下情况会使用：

* 请求 `StorageStatus` [注册](StorageStatus.md#addBlock)或[获取数据块状态](StorageStatus.md#getBlock)，或调用其 [updateStorageInfo](StorageStatus.md#updateStorageInfo) 时
* 调用 `LocalRDDCheckpointData` 的 [doCheckpoint](../rdd/LocalRDDCheckpointData.md#doCheckpoint) 时
* 调用 `RDD` 的 [getOrCompute](../rdd/RDD.md#getOrCompute) 时
* 从 `DAGScheduler` 获取[已缓存 RDD 分区所在的 BlockManager（executor）](../scheduler/DAGScheduler.md#getCacheLocs)时
* 调用 `BlockManagerMasterEndpoint` 的 [removeRdd](BlockManagerMasterEndpoint.md#removeRdd) 时
* 针对 `RDDBlockId` 执行 [onBlockUpdated](../status/AppStatusListener.md#onBlockUpdated)，进而调用 `AppStatusListener` 的 [updateRDDBlock](../status/AppStatusListener.md#updateRDDBlock) 时

启用配置属性 [spark.rdd.compress](../configuration-properties.md#spark.rdd.compress) 时，Spark 会[压缩](../serializer/SerializerManager.md#shouldCompress) RDD 数据块

### ShuffleBlockBatchId { #ShuffleBlockBatchId }

用于……FIXME 的 `BlockId`

### ShuffleBlockChunkId { #ShuffleBlockChunkId }

用于[基于推送的 Shuffle](../push-based-shuffle.md) 中 shuffle 数据块分片的 `BlockId`：

* 标识符 `shuffleId`
* 标识符 `shuffleMergeId`
* 标识符 `reduceId`
* 标识符 `chunkId`

[名称](#name)使用模式 `shuffleChunk_[shuffleId]_[shuffleMergeId]_[reduceId]_[chunkId]`

### ShuffleBlockId { #ShuffleBlockId }

用于 shuffle 数据块的 `BlockId`：

* 标识符 `shuffleId`
* 标识符 `mapId`
* 标识符 `reduceId`

[名称](#name)使用前缀 **shuffle_**

以下情况会使用：

* 调用 `ShuffleBlockFetcherIterator` 的 [throwFetchFailedException](ShuffleBlockFetcherIterator.md#throwFetchFailedException) 时
* 调用 `MapOutputTracker` 工具的 [convertMapStatuses](../scheduler/MapOutputTracker.md#convertMapStatuses) 时
* 请求 `NettyBlockRpcServer` [处理 FetchShuffleBlocks 消息](NettyBlockRpcServer.md#FetchShuffleBlocks)时
* 调用 `ExternalSorter` 的 [writePartitionedMapOutput](../shuffle/ExternalSorter.md#writePartitionedMapOutput) 时
* 调用 `ShuffleBlockFetcherIterator` 的 [mergeContinuousShuffleBlockIdsIfNeeded](ShuffleBlockFetcherIterator.md#mergeContinuousShuffleBlockIdsIfNeeded) 时
* 调用 `IndexShuffleBlockResolver` 的 [getBlockData](../shuffle/IndexShuffleBlockResolver.md#getBlockData) 时

启用配置属性 [spark.shuffle.compress](../configuration-properties.md#spark.shuffle.compress) 时，Spark 会[压缩](../serializer/SerializerManager.md#shouldCompress) shuffle 数据块

### ShuffleChecksumBlockId { #ShuffleChecksumBlockId }

用于……FIXME 的 `BlockId`

### ShuffleDataBlockId { #ShuffleDataBlockId }

用于……FIXME 的 `BlockId`

### ShuffleIndexBlockId { #ShuffleIndexBlockId }

用于……FIXME 的 `BlockId`

### ShuffleMergedBlockId { #ShuffleMergedBlockId }

用于……FIXME 的 `BlockId`

### ShuffleMergedDataBlockId { #ShuffleMergedDataBlockId }

用于……FIXME 的 `BlockId`

### ShuffleMergedIndexBlockId { #ShuffleMergedIndexBlockId }

用于……FIXME 的 `BlockId`

### ShuffleMergedMetaBlockId { #ShuffleMergedMetaBlockId }

用于……FIXME 的 `BlockId`

### ShufflePushBlockId { #ShufflePushBlockId }

用于……FIXME 的 `BlockId`

### StreamBlockId { #StreamBlockId }

用于……FIXME 的 `BlockId`：

* `streamId`
* `uniqueId`

使用以下[名称](#name)：

```text
input-[streamId]-[uniqueId]
```

用于 Spark Streaming

### TaskResultBlockId { #TaskResultBlockId }

用于……FIXME 的 `BlockId`

### TempLocalBlockId { #TempLocalBlockId }

用于……FIXME 的 `BlockId`

### TempShuffleBlockId { #TempShuffleBlockId }

用于……FIXME 的 `BlockId`

### TestBlockId { #TestBlockId }

用于……FIXME 的 `BlockId`

## 按名称创建 BlockId { #apply }

```scala
apply(
  name: String): BlockId
```

`apply` 根据给定名称的前缀区分不同类型的 `BlockId`，并创建相应类型的 [BlockId](#implementations)。

以下情况会使用 `apply`：

* 请求 `NettyBlockRpcServer` 处理 [OpenBlocks](NettyBlockRpcServer.md#OpenBlocks)、[UploadBlock](NettyBlockRpcServer.md#UploadBlock) 消息，或调用其 [receiveStream](NettyBlockRpcServer.md#receiveStream) 时
* 请求 `UpdateBlockInfo` 反序列化（`readExternal`）时
* 从 `DiskBlockManager` 获取[所有数据块（来自存储在磁盘上的文件）](DiskBlockManager.md#getAllBlocks)时
* 调用 `ShuffleBlockFetcherIterator` 的 [sendRequest](ShuffleBlockFetcherIterator.md#sendRequest) 时
* 使用 `JsonProtocol` 工具执行 [accumValueFromJson](../history-server/JsonProtocol.md#accumValueFromJson)、[taskMetricsFromJson](../history-server/JsonProtocol.md#taskMetricsFromJson) 和 [blockUpdatedInfoFromJson](../history-server/JsonProtocol.md#blockUpdatedInfoFromJson) 时
