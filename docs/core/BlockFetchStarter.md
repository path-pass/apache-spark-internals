# BlockFetchStarter { #blockfetchstarter }

*BlockFetchStarter* 是……FIXME……用于 [createAndStart](#createAndStart) 的[契约](#contract)。

<span id="contract"></span>

<span id="createAndStart"></span>

```java
void createAndStart(String[] blockIds, BlockFetchingListener listener)
   throws IOException, InterruptedException;
```

以下情况会使用 `createAndStart`：

* 在 [maxIORetries](../network/TransportConf.md#io.maxRetries) 为 `0` 的情况下调用 `NettyBlockTransferService` 的 [fetchBlocks](../storage/NettyBlockTransferService.md#fetchBlocks) 时

* 调用 `RetryingBlockFetcher` 的 [fetchAllOutstanding](RetryingBlockFetcher.md#fetchAllOutstanding) 时
