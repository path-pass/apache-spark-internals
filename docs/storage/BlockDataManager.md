# BlockDataManager { #blockdatamanager }

`BlockDataManager` 是[数据块存储管理器](#implementations)的[抽象](#contract)，这些管理器负责管理数据块的存储，又称 _数据块存储管理 API_。

`BlockDataManager` 使用 [BlockId](BlockId.md) 唯一标识数据块，并用 `ManagedBuffer` 表示数据块。

初始化 [BlockTransferService](BlockTransferService.md#init) 时会使用 `BlockDataManager`。

创建 [NettyBlockRpcServer](NettyBlockRpcServer.md) 时会使用 `BlockDataManager`。

## 契约 { #contract }

### <span id="diagnoseShuffleBlockCorruption"> diagnoseShuffleBlockCorruption { #diagnoseshuffleblockcorruption }

```scala
diagnoseShuffleBlockCorruption(
  blockId: BlockId,
  checksumByReader: Long,
  algorithm: String): Cause
```

### <span id="getHostLocalShuffleData"> getHostLocalShuffleData { #gethostlocalshuffledata }

```scala
getHostLocalShuffleData(
  blockId: BlockId,
  dirs: Array[String]): ManagedBuffer
```

以下情况会使用：

* 调用 `ShuffleBlockFetcherIterator` 的 [fetchHostLocalBlock](ShuffleBlockFetcherIterator.md#fetchHostLocalBlock) 时

### <span id="getLocalBlockData"> getLocalBlockData { #getlocalblockdata }

```scala
getLocalBlockData(
  blockId: BlockId): ManagedBuffer
```

以下情况会使用：

* 请求 `NettyBlockRpcServer` [接收请求](NettyBlockRpcServer.md#receive)（`OpenBlocks` 和 `FetchShuffleBlocks`）时

### <span id="getLocalDiskDirs"> getLocalDiskDirs { #getlocaldiskdirs }

```scala
getLocalDiskDirs: Array[String]
```

以下情况会使用：

* 请求 `NettyBlockRpcServer` [处理 GetLocalDirsForExecutors 请求](NettyBlockRpcServer.md#receive)时

### <span id="putBlockData"> putBlockData { #putblockdata }

```scala
putBlockData(
  blockId: BlockId,
  data: ManagedBuffer,
  level: StorageLevel,
  classTag: ClassTag[_]): Boolean
```

将给定 [BlockId](BlockId.md) 对应的数据块以 `ManagedBuffer` 的形式存储（_写入_）。成功完成时返回 `true`，失败时返回 `false`。

以下情况会使用：

* 请求 `NettyBlockRpcServer` [接收 UploadBlock 请求](NettyBlockRpcServer.md#UploadBlock)时

### <span id="putBlockDataAsStream"> putBlockDataAsStream { #putblockdataasstream }

```scala
putBlockDataAsStream(
  blockId: BlockId,
  level: StorageLevel,
  classTag: ClassTag[_]): StreamCallbackWithID
```

以下情况会使用：

* 调用 `NettyBlockRpcServer` 的 [receiveStream](NettyBlockRpcServer.md#receiveStream) 时

### <span id="releaseLock"> releaseLock { #releaselock }

```scala
releaseLock(
  blockId: BlockId,
  taskContext: Option[TaskContext]): Unit
```

以下情况会使用：

* 调用 `TorrentBroadcast` 的 [releaseBlockManagerLock](../broadcast-variables/TorrentBroadcast.md#releaseBlockManagerLock) 时
* 调用 `BlockManager` 的 [handleLocalReadFailure](BlockManager.md#handleLocalReadFailure)、[getLocalValues](BlockManager.md#getLocalValues)、[getOrElseUpdate](BlockManager.md#getOrElseUpdate)、[doPut](BlockManager.md#doPut)、[releaseLockAndDispose](BlockManager.md#releaseLockAndDispose) 时

## 实现 { #implementations }

* [BlockManager](BlockManager.md)
