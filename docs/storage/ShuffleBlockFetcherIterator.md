# ShuffleBlockFetcherIterator { #shuffleblockfetcheriterator }

`ShuffleBlockFetcherIterator` 是一个 `Iterator[(BlockId, InputStream)]`（[Scala]({{ scala.api }}/scala/collection/Iterator.html)），它从[本地](#blockManager)或远程 [BlockManager](BlockManager.md) 拉取 shuffle 数据块，并以 `InputStream` 的形式提供这些数据块。

`ShuffleBlockFetcherIterator` 支持对 shuffle 数据块进行[同步迭代](#next)，调用方可以采用流水线化的方式，边接收数据块边处理。

当[已处理的数据块数量](#numBlocksProcessed)不小于[要拉取的数据块总数](#numBlocksToFetch)时，`ShuffleBlockFetcherIterator` 就耗尽了，[不能再提供元素](#hasNext)。

`ShuffleBlockFetcherIterator` 会[限制远程拉取](#fetchUpToMaxBytes)，以免消耗过多内存。

## 创建实例 { #creating-instance }

创建 `ShuffleBlockFetcherIterator` 需要以下参数：

* <span id="context"> [TaskContext](../scheduler/TaskContext.md)
* <span id="shuffleClient"> [BlockStoreClient](BlockStoreClient.md)
* <span id="blockManager"> [BlockManager](BlockManager.md)
* <span id="blocksByAddress"> 按[地址](BlockManagerId.md)分组的待拉取[数据块](BlockId.md)（`Iterator[(BlockManagerId, Seq[(BlockId, Long, Int)])]`）
* <span id="streamWrapper"> 流包装函数（`(BlockId, InputStream) => InputStream`）
* <span id="maxBytesInFlight"> [spark.reducer.maxSizeInFlight](../configuration-properties.md#spark.reducer.maxSizeInFlight)
* <span id="maxReqsInFlight"> [spark.reducer.maxReqsInFlight](../configuration-properties.md#spark.reducer.maxReqsInFlight)
* <span id="maxBlocksInFlightPerAddress"> [spark.reducer.maxBlocksInFlightPerAddress](../configuration-properties.md#spark.reducer.maxBlocksInFlightPerAddress)
* <span id="maxReqSizeShuffleToMem"> [spark.network.maxRemoteBlockSizeFetchToMem](../configuration-properties.md#spark.network.maxRemoteBlockSizeFetchToMem)
* <span id="detectCorrupt"> [spark.shuffle.detectCorrupt](../configuration-properties.md#spark.shuffle.detectCorrupt)
* <span id="detectCorruptUseExtraMemory"> [spark.shuffle.detectCorrupt.useExtraMemory](../configuration-properties.md#spark.shuffle.detectCorrupt.useExtraMemory)
* <span id="shuffleMetrics"> [ShuffleReadMetricsReporter](../shuffle/ShuffleReadMetricsReporter.md)
* <span id="doBatchFetch"> `doBatchFetch` 标志

创建过程中，`ShuffleBlockFetcherIterator` 会[初始化自身](#initialize)。

以下情况会创建 `ShuffleBlockFetcherIterator`：

* 请求 `BlockStoreShuffleReader` [为 reduce 任务读取合并后的键值记录](../shuffle/BlockStoreShuffleReader.md#read)时

### 初始化 { #initialize }

```scala
initialize(): Unit
```

`initialize` 注册一个[任务清理回调](#onCompleteCallback)，并从远程和本地 storage:BlockManager.md[BlockManager] 拉取 shuffle 数据块。

在内部，`initialize` 借助 [TaskContext](#context) [注册](../scheduler/TaskContext.md#addTaskCompletionListener) [ShuffleFetchCompletionListener](#onCompleteCallback)，用于执行 [cleanup](#cleanup)。

`initialize` 执行 [partitionBlocksByFetchMode](#partitionBlocksByFetchMode)。

`initialize`……FIXME

### partitionBlocksByFetchMode { #partitionBlocksByFetchMode }

```scala
partitionBlocksByFetchMode(): ArrayBuffer[FetchRequest]
```

`partitionBlocksByFetchMode`……FIXME

### collectFetchRequests { #collectFetchRequests }

```scala
collectFetchRequests(
  address: BlockManagerId,
  blockInfos: Seq[(BlockId, Long, Int)],
  collectedRemoteRequests: ArrayBuffer[FetchRequest]): Unit
```

`collectFetchRequests`……FIXME

### createFetchRequests { #createFetchRequests }

```scala
createFetchRequests(
  curBlocks: Seq[FetchBlockInfo],
  address: BlockManagerId,
  isLast: Boolean,
  collectedRemoteRequests: ArrayBuffer[FetchRequest]): Seq[FetchBlockInfo]
```

`createFetchRequests`……FIXME

## fetchUpToMaxBytes { #fetchUpToMaxBytes }

```scala
fetchUpToMaxBytes(): Unit
```

`fetchUpToMaxBytes`……FIXME

以下情况会使用 `fetchUpToMaxBytes`：

* 调用 `ShuffleBlockFetcherIterator` 的 [initialize](#initialize) 和 [next](#next) 时

## 发送远程 shuffle 数据块拉取请求 { #sendRequest }

```scala
sendRequest(
  req: FetchRequest): Unit
```

`sendRequest` 会记录如下 DEBUG 日志：

```text
Sending request for [n] blocks ([size]) from [hostPort]
```

`sendRequest` 把 `FetchRequest` 中所有数据块的总大小累加到内部计数器 [bytesInFlight](#bytesInFlight)，并让内部计数器 [reqsInFlight](#reqsInFlight) 加一。

`sendRequest` 传入一个新的 [BlockFetchingListener](#BlockFetchingListener)，请求 [ShuffleClient](#shuffleClient) [拉取数据块](#fetchBlocks)；如果 `FetchRequest` 中所有数据块的总大小超过 [maxReqSizeShuffleToMem](#maxReqSizeShuffleToMem)，还会传入当前 `ShuffleBlockFetcherIterator`。

以下情况会使用 `sendRequest`：

* 请求 `ShuffleBlockFetcherIterator` [拉取远程 shuffle 数据块](#fetchUpToMaxBytes)时

### BlockFetchingListener { #BlockFetchingListener }

`sendRequest` 创建一个新的 [BlockFetchingListener](../core/BlockFetchingListener.md)，用于接收 shuffle 数据块拉取请求[成功](#onBlockFetchSuccess)或[失败](#onBlockFetchFailure)的通知。

#### onBlockFetchSuccess { #onBlockFetchSuccess }

执行 [onBlockFetchSuccess](../core/BlockFetchingListener.md#onBlockFetchSuccess) 时，如果当前迭代器未处于[僵尸](#isZombie)状态，`BlockFetchingListener` 会向队列 [results](#results) 添加一个 `SuccessFetchResult`，并记录如下 DEBUG 日志：

```text
remainingBlocks: [remainingBlocks]
```

最后，`onBlockFetchSuccess` 会记录如下 TRACE 日志：

```text
Got remote block [blockId] after [time]
```

#### onBlockFetchFailure { #onBlockFetchFailure }

执行 [onBlockFetchFailure](../core/BlockFetchingListener.md#onBlockFetchFailure) 时，`BlockFetchingListener` 会向队列 [results](#results) 添加一个 `FailureFetchResult`，并记录如下 ERROR 日志：

```text
Failed to get block(s) from [host]:[port]
```

## FetchResults { #results }

```scala
results: LinkedBlockingQueue[FetchResult]
```

`ShuffleBlockFetcherIterator` 使用一个存放 `FetchResult` 的内部 FIFO 阻塞队列（[Java]({{ java.api }}/java/util/concurrent/LinkedBlockingQueue.html)）。

`results` 用于[获取下一个元素](#next)。

对于远程数据块，`FetchResult` 在 [sendRequest](#sendRequest) 中添加：

* `BlockFetchingListener` 收到 [onBlockFetchSuccess](../core/BlockFetchingListener.md#onBlockFetchSuccess) 通知后，添加 `SuccessFetchResult`
* `BlockFetchingListener` 收到 [onBlockFetchFailure](../core/BlockFetchingListener.md#onBlockFetchFailure) 通知后，添加 `FailureFetchResult`

对于本地数据块，`FetchResult` 在 [fetchLocalBlocks](#fetchLocalBlocks) 中添加：

* [BlockManager](#blockManager) 成功执行 [getLocalBlockData](BlockManager.md#getLocalBlockData) 后，添加 `SuccessFetchResult`
* 否则添加 `FailureFetchResult`

对于本地数据块，`FetchResult` 在 [fetchHostLocalBlock](#fetchHostLocalBlock) 中添加：

* [BlockManager](#blockManager) 成功执行 [getHostLocalShuffleData](BlockManager.md#getHostLocalShuffleData) 后，添加 `SuccessFetchResult`
* 否则添加 `FailureFetchResult`

在 [fetchHostLocalBlocks](#fetchHostLocalBlocks) 中也可能添加 `FailureFetchResult`。

在 [cleanup](#cleanup) 中清理

## hasNext { #hasNext }

```scala
hasNext: Boolean
```

`hasNext` 是 `Iterator`（[Scala]({{ scala.api }}/scala/collection/Iterator.html#hasNext:Boolean)）抽象的一部分，用于测试该迭代器能否再提供一个元素。

当 [numBlocksProcessed](#numBlocksProcessed) 小于 [numBlocksToFetch](#numBlocksToFetch) 时，`hasNext` 为 `true`。

## 获取下一个元素 { #next }

```scala
next(): (BlockId, InputStream)
```

`next` 将计数器 [numBlocksProcessed](#numBlocksProcessed) 的值加一。

`next` 取出并移除队列 [results](#results) 的队首元素。

`next` 调用 [ShuffleReadMetricsReporter](#shuffleMetrics) 的 [incFetchWaitTime](../shuffle/ShuffleReadMetricsReporter.md#incFetchWaitTime)。

`next`……FIXME

如果[没有剩余元素](#hasNext)，`next` 会抛出 `NoSuchElementException`。

`next` 是 `Iterator`（[Scala]({{ scala.api }}/scala/collection/Iterator.html#next():A)）抽象的一部分，用于产生该迭代器的下一个元素。

## numBlocksProcessed { #numBlocksProcessed }

已[拉取并消费](#next)的数据块数量

## numBlocksToFetch { #numBlocksToFetch }

要[拉取并消费](#next)的数据块总数

`ShuffleBlockFetcherIterator` 最多可以[产生](#hasNext) `numBlocksToFetch` 个元素。

每次调用 `ShuffleBlockFetcherIterator` 的 [partitionBlocksByFetchMode](#partitionBlocksByFetchMode) 时，该方法都会增大 `numBlocksToFetch` 的值，并记录如下 INFO 日志：

```text
Getting [numBlocksToFetch] non-empty blocks out of [totalBlocks] blocks
```

## releaseCurrentResultBuffer { #releaseCurrentResultBuffer }

```scala
releaseCurrentResultBuffer(): Unit
```

`releaseCurrentResultBuffer`……FIXME

以下情况会使用 `releaseCurrentResultBuffer`：

* 调用 `ShuffleBlockFetcherIterator` 的 [cleanup](#cleanup) 时
* 调用 `BufferReleasingInputStream` 的 `close` 时

## ShuffleFetchCompletionListener { #onCompleteCallback }

[创建](#creating-instance) `ShuffleBlockFetcherIterator` 时，它会创建一个 [ShuffleFetchCompletionListener](ShuffleFetchCompletionListener.md)。

执行 [initialize](#initialize) 和 [toCompletionIterator](#toCompletionIterator) 时，会使用 `ShuffleFetchCompletionListener`。

## 清理 { #cleanup }

```scala
cleanup(): Unit
```

`cleanup` 把该 `ShuffleBlockFetcherIterator` 标记为[僵尸](#isZombie)。

`cleanup` [释放当前结果缓冲区](#releaseCurrentResultBuffer)。

`cleanup` 遍历内部队列 [results](#results)，对于每个 `SuccessFetchResult`，都会更新 shuffle 任务的远程读取字节数和远程拉取数据块数这两项指标，最后释放相应的托管缓冲区。

## bytesInFlight { #bytesInFlight }

正在拉取的远程 shuffle 数据块的总字节数

[创建](#creating-instance) `ShuffleBlockFetcherIterator` 时初始为 `0`

每次执行 [sendRequest](#sendRequest) 时增加，每次执行 [next](#next) 时减少。

每次[拉取远程 shuffle 数据块](#fetchUpToMaxBytes)时，`ShuffleBlockFetcherIterator` 都会确保 `bytesInFlight` 始终小于 [maxBytesInFlight](#maxBytesInFlight) 。

## reqsInFlight { #reqsInFlight }

尚未完成的远程 shuffle 数据块拉取请求数。

[创建](#creating-instance) `ShuffleBlockFetcherIterator` 时初始为 `0`

每次执行 [sendRequest](#sendRequest) 时增加，每次执行 [next](#next) 时减少。

每次[拉取远程 shuffle 数据块](#fetchUpToMaxBytes)时，`ShuffleBlockFetcherIterator` 都会确保 `reqsInFlight` 始终小于 [maxReqsInFlight](#maxReqsInFlight) 。

## isZombie { #isZombie }

控制 `ShuffleBlockFetcherIterator` 是否仍处于活动状态，以及是否在 [shuffle 数据块拉取成功](#onBlockFetchSuccess)时记录 `SuccessFetchResult`。

[创建](#creating-instance) `ShuffleBlockFetcherIterator` 时初始为 `false`

在 [cleanup](#cleanup) 中启用，即设为 `true`。

启用后，[registerTempFileToClean](#registerTempFileToClean) 不做任何操作。

## DownloadFileManager { #DownloadFileManager }

`ShuffleBlockFetcherIterator` 是一种 [DownloadFileManager](../shuffle/DownloadFileManager.md)。

## throwFetchFailedException { #throwFetchFailedException }

```scala
throwFetchFailedException(
  blockId: BlockId,
  mapIndex: Int,
  address: BlockManagerId,
  e: Throwable,
  message: Option[String] = None): Nothing
```

如果定义了 `message`，`throwFetchFailedException` 就使用它，否则使用给定 `Throwable` 的消息。

最后，如果 [BlockId](BlockId.md) 是 `ShuffleBlockId` 或 `ShuffleBlockBatchId`，`throwFetchFailedException` 会抛出 [FetchFailedException](../shuffle/FetchFailedException.md)。否则，`throwFetchFailedException` 会抛出 `SparkException`：

```text
Failed to get block [blockId], which is not a shuffle block
```

以下情况会使用 `throwFetchFailedException`：

* 调用 `ShuffleBlockFetcherIterator` 的 [next](#next) 时
* 调用 `BufferReleasingInputStream` 的 `tryOrFetchFailedException` 时

## 日志 { #logging }

为 `org.apache.spark.storage.ShuffleBlockFetcherIterator` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.storage.ShuffleBlockFetcherIterator=ALL
```

参见[日志](../spark-logging.md)。
