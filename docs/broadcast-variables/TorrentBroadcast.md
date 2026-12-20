# TorrentBroadcast { #torrentbroadcast }

`TorrentBroadcast` 是一种 [Broadcast](Broadcast.md)，它使用类似 BitTorrent 的协议分发广播数据块。

![TorrentBroadcast：使用 BitTorrent 进行广播](../images/sparkcontext-broadcast-bittorrent.png)

## 创建实例 { #creating-instance }

创建 `TorrentBroadcast` 需要以下参数：

* <span id="obj"> 广播值（类型为 `T`）
* <span id="id"> 标识符

以下情况会创建 `TorrentBroadcast`：

* 向 `TorrentBroadcastFactory` 请求[新的广播变量](TorrentBroadcastFactory.md#newBroadcast)时

## <span id="broadcastId"> BroadcastBlockId { #broadcastblockid }

[创建](#creating-instance)时，`TorrentBroadcast` 用 [id](#id) 创建一个 [BroadcastBlockId](../storage/BlockId.md#BroadcastBlockId)

## <span id="numBlocks"> 数据块分块数 { #number-of-block-chunks }

`TorrentBroadcast` 用 `numBlocks` 表示广播变量的数据块数（即[创建](#creating-instance)时[切分成](#writeBlocks)的块数）。

## <span id="_value"> transient 惰性广播值 { #transient-lazy-broadcast-value }

```scala
_value: T
```

`TorrentBroadcast` 用 transient 内部字段 `_value` 保存按需[计算](#readBroadcastBlock)（之后缓存）的值。

`_value` 是一个 `@transient private lazy val`，用到了以下 Scala 语言特性：

1. 将 `TorrentBroadcast` 序列化并通过网络发送给 executor 时，不会序列化该字段（之后必须[重新计算](#readBroadcastBlock)）
1. 该字段采用惰性初始化，首次访问时才创建实例，随后缓存起来

## <span id="getValue"> 值 { #value }

```scala
getValue(): T
```

如果 transient 内部字段 [_value](#_value) 中已有值（非 `null`），`getValue` 就使用它。

否则，`getValue` [读取广播数据块](#readBroadcastBlock)（从本地 [BroadcastManager](BroadcastManager.md)、[BlockManager](../storage/BlockManager.md) 读取，或退回到 [readBlocks](#readBlocks)）。

`getValue` 把该对象保存到内部字段 [_value](#_value) 中。

---

`getValue` 是 [Broadcast](Broadcast.md#getValue) 抽象的一部分。

### <span id="readBroadcastBlock"> 读取广播数据块 { #reading-broadcast-block }

```scala
readBroadcastBlock(): T
```

`readBroadcastBlock` 根据 [BroadcastBlockId](#broadcastId) 在 [BroadcastManager](BroadcastManager.md) 的缓存中查找广播值，找到就返回。

否则，`readBroadcastBlock` 执行 [setConf](#setConf)，并从 [BlockManager](../storage/BlockManager.md) 获取[本地存储的广播数据](../storage/BlockManager.md#getLocalValues)。

如果在本地找到了广播数据块，`readBroadcastBlock` 请求 `BroadcastManager` [缓存它](BroadcastManager.md#cachedValues)，并返回该值。

如果本地没有找到，`readBroadcastBlock` 用 [numBlocks](#numBlocks) 乘以 [blockSize](#blockSize) 估算广播数据块的大小，并记录如下 INFO 日志：

```text
Started reading broadcast variable [id] with [numBlocks] pieces
(estimated total size [estimatedTotalSize])
```

`readBroadcastBlock` 执行 [readBlocks](#readBlocks)，并记录如下 INFO 日志：

```text
Reading broadcast variable [id] took [time] ms
```

`readBroadcastBlock` 使用 [Serializer](../serializer/Serializer.md) 和 [CompressionCodec](#compressionCodec)，[把各分块合并还原为一个对象](#unBlockifyObject)。

`readBroadcastBlock` 请求 [BlockManager](../storage/BlockManager.md) [存储合并后的副本](../storage/BlockManager.md#putSingle)（这样该 executor 上的其他任务就无需再次拉取）。`readBroadcastBlock` 使用存储级别 `MEMORY_AND_DISK`，并关闭 `tellMaster` 标志。

`readBroadcastBlock` 请求 `BroadcastManager` [缓存它](BroadcastManager.md#cachedValues)，并返回该值。

### <span id="unBlockifyObject"> 合并还原广播值 { #unblockifying-broadcast-value }

```scala
unBlockifyObject(
  blocks: Array[InputStream],
  serializer: Serializer,
  compressionCodec: Option[CompressionCodec]): T
```

`unBlockifyObject`……FIXME

### <span id="readBlocks"> 读取广播数据块的分块 { #reading-broadcast-block-chunks }

```scala
readBlocks(): Array[BlockData]
```

`readBlocks` 为 [numBlocks](#numBlocks) 个分块创建一个 [BlockData](../storage/BlockData.md) 集合。

对于每个数据块（按 0 到 [numBlocks](#numBlocks) 之间的数据块 ID 随机选取），`readBlocks` 用广播变量的 [id](#id) 和分块标识（前缀 `piece` 后接数据块 ID）创建一个 [BroadcastBlockId](../storage/BlockId.md#BroadcastBlockId)。

`readBlocks` 会记录如下 DEBUG 日志：

```text
Reading piece [pieceId] of [broadcastId]
```

`readBlocks` 先调用 `BlockManager` 的 [getLocalBytes](../storage/BlockManager.md#getLocalBytes)，尝试在本地查找该分块；如果找到，就把引用（按分块 ID）存入本地的数据块数组。

如果本地 `BlockManager` 中没有找到，`readBlocks` 调用 `BlockManager` 的 [getRemoteBytes](../storage/BlockManager.md#getRemoteBytes)。

启用 [checksumEnabled](#checksumEnabled) 时，`readBlocks`……FIXME

`readBlocks` 请求 `BlockManager` 以存储级别 `MEMORY_AND_DISK_SER` [存储该分块](../storage/BlockManager.md#putBytes)（这样该 executor 上的其他任务就无需再次拉取），并上报给 driver（这样其他 executor 也可以从该 executor 拉取这些分块）。

`readBlocks` 为该分块创建一个 [ByteBufferBlockData](../storage/BlockData.md#ByteBufferBlockData)，并存入数组 `blocks`。

---

如果某个数据块在本地和远程都获取不到，`readBlocks` 会抛出 `SparkException`：

```text
Failed to get [pieceId] of [broadcastId]
```

## <span id="compressionCodec"> CompressionCodec { #compressioncodec }

```scala
compressionCodec: Option[CompressionCodec]
```

`TorrentBroadcast` 为 [writeBlocks](#writeBlocks) 和 [readBroadcastBlock](#readBroadcastBlock) 配置 `CompressionCodec` 时，会用到配置属性 [spark.broadcast.compress](../configuration-properties.md#spark.broadcast.compress)。

## <span id="blockSize"> 广播数据块的分块大小 { #broadcast-block-chunk-size }

`TorrentBroadcast` 用配置属性 [spark.broadcast.blockSize](../configuration-properties.md#spark.broadcast.blockSize) 作为广播数据块分块（*piece*）的大小。

`TorrentBroadcast` 在 [writeBlocks](#writeBlocks) 和 [readBroadcastBlock](#readBroadcastBlock) 中使用该大小。

## <span id="writeBlocks">（向 BlockManager）持久化广播值 { #persisting-broadcast-to-blockmanager }

```scala
writeBlocks(
  value: T): Int
```

`writeBlocks` 返回将该广播变量[切分](#blockifyObject)后得到的[数据块数](#numBlocks)（*分块数*）。

完整的广播值以存储级别 `MEMORY_AND_DISK` 存入本地 `BlockManager`，各分块则以存储级别 `MEMORY_AND_DISK_SER` 存储。

以下情况会使用 `writeBlocks`：

* [创建](#numBlocks) `TorrentBroadcast` 时（只会发生在 driver 上）

---

`writeBlocks` 请求 [BlockManager](../storage/BlockManager.md) 以 [broadcastId](#broadcastId) 为标识、以存储级别 `MEMORY_AND_DISK` [存储给定的广播值](../storage/BlockManager.md#putSingle)。

`writeBlocks` 使用 [Serializer](../serializer/Serializer.md) 和可选的 [compressionCodec](#compressionCodec)，按指定的[分块大小](#blockSize)[切分对象](#blockifyObject)。

启用 [checksumEnabled](#checksumEnabled) 时，`writeBlocks`……FIXME

对于每个数据块，`writeBlocks` 用 [id](#id) 和标识符 `piece[index]` 创建一个 [BroadcastBlockId](../storage/BlockId.md#BroadcastBlockId)，并请求 `BlockManager` 以存储级别 `MEMORY_AND_DISK_SER` [存储分块字节](../storage/BlockManager.md#putBytes)，同时上报给 driver。

### <span id="blockifyObject"> 切分广播变量 { #blockifying-broadcast-variable }

```scala
blockifyObject(
  obj: T,
  blockSize: Int,
  serializer: Serializer,
  compressionCodec: Option[CompressionCodec]): Array[ByteBuffer]
```

`blockifyObject` 把输入的广播值 `obj` 切分（*blockify*）成数据块（`ByteBuffer` 分块）。`blockifyObject` 使用给定的 [Serializer](../serializer/Serializer.md)，配合可选的 `CompressionCodec`，把该值以序列化格式写入分块大小为 `blockSize` 的 `ChunkedByteBufferOutputStream`。

### <span id="writeBlocks-exceptions"> 错误处理 { #error-handling }

发生任何错误时，`writeBlocks` 会记录如下 ERROR 日志，并请求本地 `BlockManager` [移除该广播](../storage/BlockManager.md#removeBroadcast)。

```text
Store broadcast [broadcastId] fail, remove all pieces of the broadcast
```

---

如果存储值本身时出错，`writeBlocks` 会抛出 `SparkException`：

```text
Failed to store [broadcastId] in BlockManager
```

---

如果在存储广播值切分后得到的各分块时出错，`writeBlocks` 会抛出 `SparkException`：

```text
Failed to store [pieceId] of [broadcastId] in local BlockManager
```

## <span id="doDestroy"> 销毁变量 { #destroying-variable }

```scala
doDestroy(
  blocking: Boolean): Unit
```

`doDestroy` 在 Spark 应用程序的所有节点（driver 和 executor）上[移除与该广播变量关联的持久化状态](#unpersist)。

`doDestroy` 是 [Broadcast](Broadcast.md#doDestroy) 抽象的一部分。

## <span id="doUnpersist"> 取消持久化变量 { #unpersisting-variable }

```scala
doUnpersist(
  blocking: Boolean): Unit
```

`doUnpersist` 只在 executor 上[移除与该广播变量关联的持久化状态](#unpersist)。

`doUnpersist` 是 [Broadcast](Broadcast.md#doUnpersist) 抽象的一部分。

## <span id="unpersist"> 移除广播变量的持久化状态（广播数据块） { #removing-persisted-state-broadcast-blocks-of-broadcast-variable }

```scala
unpersist(
  id: Long,
  removeFromDriver: Boolean,
  blocking: Boolean): Unit
```

`unpersist` 会记录如下 DEBUG 日志：

```text
Unpersisting TorrentBroadcast [id]
```

最后，`unpersist` 请求 [BlockManagerMaster](../storage/BlockManagerMaster.md) [移除给定广播的数据块](../storage/BlockManagerMaster.md#removeBroadcast)。

以下情况会使用 `unpersist`：

* 调用 `TorrentBroadcast` 的 [unpersist](#doUnpersist) 和 [destroy](#doDestroy) 时
* 调用 `TorrentBroadcastFactory` 的 [unbroadcast](TorrentBroadcastFactory.md#unbroadcast) 时

## <span id="setConf"> setConf { #setconf }

```scala
setConf(
  conf: SparkConf): Unit
```

`setConf` 用给定的 [SparkConf](../SparkConf.md) 初始化 [compressionCodec](#compressionCodec)、[blockSize](#blockSize) 和 [checksumEnabled](#checksumEnabled)。

以下情况会使用 `setConf`：

* [创建](#creating-instance) `TorrentBroadcast` 以及（在 executor 上反序列化时）[重新创建](#readBroadcastBlock)它时

## 日志 { #logging }

为 `org.apache.spark.broadcast.TorrentBroadcast` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.broadcast.TorrentBroadcast=ALL
```

参见[日志](../spark-logging.md)。
