# RetryingBlockFetcher { #retryingblockfetcher }

*RetryingBlockFetcher* 是……FIXME

以下情况会<<creating-instance, 创建>> RetryingBlockFetcher 并立即<<start, 启动>>它：

* 在 network:TransportConf.md#io.maxRetries[maxIORetries] 大于 `0`（默认如此）的情况下调用 `NettyBlockTransferService` 的 storage:NettyBlockTransferService.md#fetchBlocks[fetchBlocks] 时

调用 RetryingBlockFetcher 的 <<start, start>> 方法以及随后调用 <<initiateRetry, initiateRetry>> 方法时，它会使用 <<fetchStarter, BlockFetchStarter>> 执行 core:BlockFetchStarter.md#createAndStart[createAndStart]。

[[outstandingBlocksIds]]
RetryingBlockFetcher 使用内部注册表 `outstandingBlocksIds` 记录尚待拉取的数据块 ID。<<creating-instance, 创建>>时，它的初始值就是<<blockIds, 要拉取的数据块 ID>>。

执行 <<initiateRetry, initiateRetry>> 时，RetryingBlockFetcher 会记录如下 INFO 日志，其中包含 <<outstandingBlocksIds, outstandingBlocksIds>> 中待拉取的数据块数量：

```
Retrying fetch ([retryCount]/[maxRetries]) for [size] outstanding blocks after [retryWaitTime] ms
```

在 <<RetryingBlockFetchListener-onBlockFetchSuccess, onBlockFetchSuccess>> 和 <<RetryingBlockFetchListener-onBlockFetchFailure, onBlockFetchFailure>> 中，<<currentListener, RetryingBlockFetchListener>> 会从 <<outstandingBlocksIds, outstandingBlocksIds>> 中移除该数据块 ID。

[[currentListener]]
RetryingBlockFetcher 使用 <<RetryingBlockFetchListener, RetryingBlockFetchListener>> 从内部注册表 <<outstandingBlocksIds, outstandingBlocksIds>> 中移除数据块 ID。

== [[creating-instance]] 创建 RetryingBlockFetcher 实例

创建 RetryingBlockFetcher 需要以下参数：

* [[conf]] network:TransportConf.md[]
* [[fetchStarter]] core:BlockFetchStarter.md[]
* [[blockIds]] 要拉取的数据块 ID
* [[listener]] core:BlockFetchingListener.md[]

== [[start]] 启动 RetryingBlockFetcher -- `start` 方法

[source, java]
----
void start()
----

`start` 只是执行 <<fetchAllOutstanding, fetchAllOutstanding>>。

以下情况会使用 `start`：

* 在 network:TransportConf.md#io.maxRetries[maxIORetries] 大于 `0`（默认如此）的情况下调用 `NettyBlockTransferService` 的 storage:NettyBlockTransferService.md#fetchBlocks[fetchBlocks] 时

== [[initiateRetry]] `initiateRetry` 内部方法

[source, java]
----
synchronized void initiateRetry()
----

`initiateRetry`……FIXME

[NOTE]
====
以下情况会使用 `initiateRetry`：

* 调用 RetryingBlockFetcher 的 <<fetchAllOutstanding, fetchAllOutstanding>> 时

* 调用 `RetryingBlockFetchListener` 的 <<RetryingBlockFetchListener-onBlockFetchFailure, onBlockFetchFailure>> 时 { #retryingblockfetchlistener-is-requested-to }
====

== [[fetchAllOutstanding]] `fetchAllOutstanding` 内部方法

[source, java]
----
void fetchAllOutstanding()
----

`fetchAllOutstanding` 针对 <<outstandingBlocksIds, outstandingBlocksIds>> 调用 <<fetchStarter, BlockFetchStarter>> 的 core:BlockFetchStarter.md#createAndStart[createAndStart]。

NOTE: 调用 RetryingBlockFetcher 的 <<start, start>> 或 <<initiateRetry, initiateRetry>> 方法时，会使用 `fetchAllOutstanding`。

== [[RetryingBlockFetchListener]] RetryingBlockFetchListener

`RetryingBlockFetchListener` 是一种 core:BlockFetchingListener.md[]，<<currentListener, RetryingBlockFetcher>> 用它从内部注册表 <<outstandingBlocksIds, outstandingBlocksIds>> 中移除数据块 ID。

=== [[RetryingBlockFetchListener-onBlockFetchSuccess]] `onBlockFetchSuccess` 方法

[source, scala]
----
void onBlockFetchSuccess(String blockId, ManagedBuffer data)
----

NOTE: `onBlockFetchSuccess` 是 core:BlockFetchingListener.md#onBlockFetchSuccess[BlockFetchingListener 契约]的一部分。

`onBlockFetchSuccess`……FIXME

=== [[RetryingBlockFetchListener-onBlockFetchFailure]] `onBlockFetchFailure` 方法

[source, scala]
----
void onBlockFetchFailure(String blockId, Throwable exception)
----

NOTE: `onBlockFetchFailure` 是 core:BlockFetchingListener.md#onBlockFetchFailure[BlockFetchingListener 契约]的一部分。

`onBlockFetchFailure`……FIXME
