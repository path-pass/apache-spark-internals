# MapOutputTracker { #mapoutputtracker }

`MapOutputTracker` 是 [shuffle map 输出位置注册表](#implementations)的[基础抽象](#contract)。

## 契约 { #contract }

### <span id="getMapSizesByExecutorId"> getMapSizesByExecutorId { #getmapsizesbyexecutorid }

```scala
getMapSizesByExecutorId(
  shuffleId: Int,
  startPartition: Int,
  endPartition: Int): Iterator[(BlockManagerId, Seq[(BlockId, Long, Int)])]
```

以下情况会使用：

* 从 `SortShuffleManager` 获取 [ShuffleReader](../shuffle/SortShuffleManager.md#getReader) 时

### <span id="getMapSizesByRange"> getMapSizesByRange { #getmapsizesbyrange }

```scala
getMapSizesByRange(
  shuffleId: Int,
  startMapIndex: Int,
  endMapIndex: Int,
  startPartition: Int,
  endPartition: Int): Iterator[(BlockManagerId, Seq[(BlockId, Long, Int)])]
```

以下情况会使用：

* 从 `SortShuffleManager` 获取 [ShuffleReader](../shuffle/SortShuffleManager.md#getReaderForRange) 时

### <span id="unregisterShuffle"> unregisterShuffle { #unregistershuffle }

```scala
unregisterShuffle(
  shuffleId: Int): Unit
```

删除指定 shuffle 阶段的 map 输出状态信息

以下情况会使用：

* 调用 `ContextCleaner` 的 [doCleanupShuffle](../core/ContextCleaner.md#doCleanupShuffle) 时
* 请求 `BlockManagerSlaveEndpoint` [处理 RemoveShuffle 消息](../storage/BlockManagerSlaveEndpoint.md#RemoveShuffle)时

## 实现 { #implementations }

* [MapOutputTrackerMaster](MapOutputTrackerMaster.md)
* [MapOutputTrackerWorker](MapOutputTrackerWorker.md)

## 创建实例 { #creating-instance }

创建 `MapOutputTracker` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)

??? note "抽象类"
    `MapOutputTracker` 是一个抽象类，不能直接创建。创建[具体的 MapOutputTracker 实现](#implementations)时，会间接创建它。

## 访问 MapOutputTracker { #accessing-mapoutputtracker }

在 driver 和 executor 上，都可以通过 [SparkEnv](../SparkEnv.md#mapOutputTracker) 访问 `MapOutputTracker`。

```scala
SparkEnv.get.mapOutputTracker
```

## <span id="trackerEndpoint"><span id="ENDPOINT_NAME"> MapOutputTracker RPC 端点 { #mapoutputtracker-rpc-endpoint }

`trackerEndpoint` 是 **MapOutputTracker** RPC 端点的 [RpcEndpointRef](../rpc/RpcEndpointRef.md)。

为 driver 和 executor [创建](../SparkEnv.md#create) `SparkEnv` 时，会初始化（注册或查找）`trackerEndpoint`。

`trackerEndpoint` 用于[同步通信](#askTracker)。

调用 `MapOutputTrackerMaster` 的 [stop](MapOutputTrackerMaster.md#stop) 时，`trackerEndpoint` 会被清空（设为 `null`）。

## <span id="unregisterShuffle"> 注销 shuffle 阶段的 map 输出状态信息 { #deregistering-map-output-status-information-of-shuffle-stage }

```scala
unregisterShuffle(
  shuffleId: Int): Unit
```

注销给定 shuffle 阶段的 map 输出状态信息

以下情况会使用：

* 请求 `ContextCleaner` [清理 shuffle](../core/ContextCleaner.md#doCleanupShuffle)时

* 请求 `BlockManagerSlaveEndpoint` [移除 shuffle](../storage/BlockManagerSlaveEndpoint.md#RemoveShuffle)时

## <span id="stop"> 停止 MapOutputTracker { #stopping-mapoutputtracker }

```scala
stop(): Unit
```

`stop` 什么也不做。

调用 `SparkEnv` 的 [stop](../SparkEnv.md#stop)（停止包括 `MapOutputTracker` 在内的所有服务）时会使用 `stop`。

## <span id="convertMapStatuses"> 将 MapStatus 转换为 BlockManagerId 及其关联的 ShuffleBlockId 和数据块大小 { #converting-mapstatuses-to-blockmanagerids-with-shuffleblockids-and-their-sizes }

```scala
convertMapStatuses(
  shuffleId: Int,
  startPartition: Int,
  endPartition: Int,
  statuses: Array[MapStatus]): Seq[(BlockManagerId, Seq[(BlockId, Long)])]
```

`convertMapStatuses` 遍历输入的 `statuses` 数组（按 map ID 索引的 [MapStatus](MapStatus.md) 条目），创建一个 [BlockManagerId](../storage/BlockManagerId.md) 集合，其中每个 `MapStatus` 条目对应一个 BlockManagerId。对于每个状态和分区的组合，都会记录相应的 [ShuffleBlockId](../storage/BlockId.md#ShuffleBlockId)（由输入的 `shuffleId`、`mapId` 和取值范围从 `startPartition` 到 `endPartition` 的 `partition` 组成）以及 [reduce 数据块的估计大小](MapStatus.md#getSizeForBlock)。

对于任何空的 `MapStatus`，`convertMapStatuses` 会记录如下 ERROR 日志：

```text
Missing an output location for shuffle [id]
```

然后 `convertMapStatuses` 抛出 `MetadataFetchFailedException`（带有 `shuffleId`、`startPartition` 和上述错误消息）。

以下情况会使用 `convertMapStatuses`：

* 按 [executor](MapOutputTrackerMaster.md#getMapSizesByExecutorId) 或[范围](#getMapSizesByRange)从 `MapOutputTrackerMaster` 获取 shuffle map 输出的大小时
* 按 [executor](MapOutputTrackerWorker.md#getMapSizesByExecutorId) 或[范围](MapOutputTrackerWorker.md#getMapSizesByRange)从 `MapOutputTrackerWorker` 获取 shuffle map 输出的大小时

## <span id="askTracker"> 向 trackerEndpoint RpcEndpointRef 发送阻塞消息 { #sending-blocking-messages-to-trackerendpoint-rpcendpointref }

```scala
askTracker[T](message: Any): T
```

`askTracker` 把输入的 `message` [发送](../rpc/RpcEndpointRef.md#askWithRetry)给 [trackerEndpoint RpcEndpointRef](#trackerEndpoint)，并等待结果。

发生异常时，`askTracker` 会记录如下 ERROR 日志，并抛出 `SparkException`。

```text
Error communicating with MapOutputTracker
```

请求 `MapOutputTracker` [远程拉取 `ShuffleDependency` 的 map 输出](#getStatuses)以及[发送单向消息](#sendTracker)时，会使用 `askTracker`。

## <span id="epoch"><span id="epochLock"> Epoch { #epoch }

[创建](#creating-instance) `MapOutputTracker` 时从 `0` 开始。

可以在 `MapOutputTrackerWorkers` 上[更新](#updateEpoch)，也可以在 driver 的 `MapOutputTrackerMaster` 上[递增](MapOutputTrackerMaster.md#incrementEpoch)。

## <span id="sendTracker"> sendTracker { #sendtracker }

```scala
sendTracker(
  message: Any): Unit
```

`sendTracker`……FIXME

以下情况会使用 `sendTracker`：

* 调用 `MapOutputTrackerMaster` 的 [stop](MapOutputTrackerMaster.md#stop) 时

## 工具方法 { #utilities }

### <span id="serializeMapStatuses"> serializeMapStatuses { #serializemapstatuses }

```scala
serializeMapStatuses(
  statuses: Array[MapStatus],
  broadcastManager: BroadcastManager,
  isLocal: Boolean,
  minBroadcastSize: Int,
  conf: SparkConf): (Array[Byte], Broadcast[Array[Byte]])
```

`serializeMapStatuses` 把给定的 map 输出位置数组序列化为高效的字节格式（用于发送给 reduce 任务）。`serializeMapStatuses` 使用 GZIP 压缩序列化后的字节。由于许多 map 输出所在的主机具有相同的主机名，这些字节的压缩率应该相当高。

在内部，`serializeMapStatuses` 创建一个 Java [ByteArrayOutputStream]({{ java.api }}/java/io/ByteArrayOutputStream.html)。

`serializeMapStatuses` 先写出 0（直接传输）。

`serializeMapStatuses` 使用之前创建的 `ByteArrayOutputStream` 创建一个 Java [GZIPOutputStream]({{ java.api }}/java/util/zip/GZIPOutputStream.html)，并写出给定的状态数组。

`serializeMapStatuses` 根据字节数组的大小，决定是返回输出流生成的字节数组，还是使用广播变量。

如果结果字节数组的大小达到或超过给定的阈值 `minBroadcastSize`，`serializeMapStatuses` 会请求输入的 `BroadcastManager` [创建一个广播变量](../broadcast-variables/BroadcastManager.md#newBroadcast)。

`serializeMapStatuses` 重置 `ByteArrayOutputStream`，重新开始。

`serializeMapStatuses` 先写出 1（广播）。

`serializeMapStatuses` 使用之前创建的 `ByteArrayOutputStream` 创建一个新的 Java `GZIPOutputStream`，并写出该广播变量。

`serializeMapStatuses` 会记录如下 INFO 日志：

```scala
Broadcast mapstatuses size = [length], actual size = [length]
```

请求 `ShuffleStatus` [序列化 shuffle map 输出状态](ShuffleStatus.md#serializedMapStatus)时会使用 `serializeMapStatuses`。

### <span id="deserializeMapStatuses"> deserializeMapStatuses { #deserializemapstatuses }

```scala
deserializeMapStatuses(
  bytes: Array[Byte],
  conf: SparkConf): Array[MapStatus]
```

`deserializeMapStatuses`……FIXME

以下情况会使用 `deserializeMapStatuses`：

* 调用 `MapOutputTrackerWorker` 的 [getStatuses](MapOutputTrackerWorker.md#getStatuses) 时
