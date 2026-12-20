# RetryingBlockFetcher { #retryingblockfetcher }

*RetryingBlockFetcher* 是……FIXME

以下情况会[创建](#creating-instance) RetryingBlockFetcher 并立即[启动](#start)它：

* 在 [maxIORetries](../network/TransportConf.md#io.maxRetries) 大于 `0`（默认如此）的情况下调用 `NettyBlockTransferService` 的 [fetchBlocks](../storage/NettyBlockTransferService.md#fetchBlocks) 时

调用 RetryingBlockFetcher 的 [start](#start) 方法以及随后调用 [initiateRetry](#initiateRetry) 方法时，它会使用 [BlockFetchStarter](#fetchStarter) 执行 [createAndStart](BlockFetchStarter.md#createAndStart)。

<span id="outstandingBlocksIds"></span>
RetryingBlockFetcher 使用内部注册表 `outstandingBlocksIds` 记录尚待拉取的数据块 ID。[创建](#creating-instance)时，它的初始值就是[要拉取的数据块 ID](#blockIds)。

执行 [initiateRetry](#initiateRetry) 时，RetryingBlockFetcher 会记录如下 INFO 日志，其中包含 [outstandingBlocksIds](#outstandingBlocksIds) 中待拉取的数据块数量：

```
Retrying fetch ([retryCount]/[maxRetries]) for [size] outstanding blocks after [retryWaitTime] ms
```

在 [onBlockFetchSuccess](#RetryingBlockFetchListener-onBlockFetchSuccess) 和 [onBlockFetchFailure](#RetryingBlockFetchListener-onBlockFetchFailure) 中，[RetryingBlockFetchListener](#currentListener) 会从 [outstandingBlocksIds](#outstandingBlocksIds) 中移除该数据块 ID。

<span id="currentListener"></span>
RetryingBlockFetcher 使用 [RetryingBlockFetchListener](#RetryingBlockFetchListener) 从内部注册表 [outstandingBlocksIds](#outstandingBlocksIds) 中移除数据块 ID。

## 创建 RetryingBlockFetcher 实例 { #creating-instance }

创建 RetryingBlockFetcher 需要以下参数：

* <span id="conf"></span> [TransportConf](../network/TransportConf.md)
* <span id="fetchStarter"></span> [BlockFetchStarter](BlockFetchStarter.md)
* <span id="blockIds"></span> 要拉取的数据块 ID
* <span id="listener"></span> [BlockFetchingListener](BlockFetchingListener.md)

## 启动 RetryingBlockFetcher -- `start` 方法 { #start }

```java
void start()
```

`start` 只是执行 [fetchAllOutstanding](#fetchAllOutstanding)。

以下情况会使用 `start`：

* 在 [maxIORetries](../network/TransportConf.md#io.maxRetries) 大于 `0`（默认如此）的情况下调用 `NettyBlockTransferService` 的 [fetchBlocks](../storage/NettyBlockTransferService.md#fetchBlocks) 时

## `initiateRetry` 内部方法 { #initiateRetry }

```java
synchronized void initiateRetry()
```

`initiateRetry`……FIXME

!!! note

    以下情况会使用 `initiateRetry`：

    * 调用 RetryingBlockFetcher 的 [fetchAllOutstanding](#fetchAllOutstanding) 时

    * 调用 `RetryingBlockFetchListener` 的 [onBlockFetchFailure](#RetryingBlockFetchListener-onBlockFetchFailure) 时

## `fetchAllOutstanding` 内部方法 { #fetchAllOutstanding }

```java
void fetchAllOutstanding()
```

`fetchAllOutstanding` 针对 [outstandingBlocksIds](#outstandingBlocksIds) 调用 [BlockFetchStarter](#fetchStarter) 的 [createAndStart](BlockFetchStarter.md#createAndStart)。

!!! note

    调用 RetryingBlockFetcher 的 [start](#start) 或 [initiateRetry](#initiateRetry) 方法时，会使用 `fetchAllOutstanding`。

## RetryingBlockFetchListener { #RetryingBlockFetchListener }

`RetryingBlockFetchListener` 是一种 [BlockFetchingListener](BlockFetchingListener.md)，[RetryingBlockFetcher](#currentListener) 用它从内部注册表 [outstandingBlocksIds](#outstandingBlocksIds) 中移除数据块 ID。

### `onBlockFetchSuccess` 方法 { #RetryingBlockFetchListener-onBlockFetchSuccess }

```scala
void onBlockFetchSuccess(String blockId, ManagedBuffer data)
```

!!! note

    `onBlockFetchSuccess` 是 [BlockFetchingListener 契约](BlockFetchingListener.md#onBlockFetchSuccess)的一部分。

`onBlockFetchSuccess`……FIXME

### `onBlockFetchFailure` 方法 { #RetryingBlockFetchListener-onBlockFetchFailure }

```scala
void onBlockFetchFailure(String blockId, Throwable exception)
```

!!! note

    `onBlockFetchFailure` 是 [BlockFetchingListener 契约](BlockFetchingListener.md#onBlockFetchFailure)的一部分。

`onBlockFetchFailure`……FIXME
