# BlockFetchStarter { #blockfetchstarter }

*BlockFetchStarter* 是……FIXME……用于 <<createAndStart, createAndStart>> 的<<contract, 契约>>。

[[contract]]
[[createAndStart]]
[source, java]
----
void createAndStart(String[] blockIds, BlockFetchingListener listener)
   throws IOException, InterruptedException;
----

以下情况会使用 `createAndStart`：

* 在 network:TransportConf.md#io.maxRetries[maxIORetries] 为 `0` 的情况下调用 `NettyBlockTransferService` 的 storage:NettyBlockTransferService.md#fetchBlocks[fetchBlocks] 时

* 调用 `RetryingBlockFetcher` 的 core:RetryingBlockFetcher.md#fetchAllOutstanding[fetchAllOutstanding] 时
