# BlockFetchingListener { #blockfetchinglistener }

`BlockFetchingListener` 是 `EventListener`（[Java]({{ java.api }}/java/util/EventListener.html)）抽象的[扩展](#contract)，用于接收[数据块拉取成功](#onBlockFetchSuccess)和[失败](#onBlockFetchFailure)的通知。

创建 [OneForOneBlockFetcher](../storage/OneForOneBlockFetcher.md)、`OneForOneBlockPusher` 和 [RetryingBlockFetcher](RetryingBlockFetcher.md) 时需要 `BlockFetchingListener`。

## 契约 { #contract }

### <span id="onBlockFetchFailure"> onBlockFetchFailure { #onblockfetchfailure }

```java
void onBlockFetchFailure(
  String blockId,
  Throwable exception)
```

### <span id="onBlockFetchSuccess"> onBlockFetchSuccess { #onblockfetchsuccess }

```java
void onBlockFetchSuccess(
  String blockId,
  ManagedBuffer data)
```

## 实现 { #implementations }

* [ShuffleBlockFetcherIterator](../storage/ShuffleBlockFetcherIterator.md#sendRequest) 中的匿名实现
* [BlockTransferService](../storage/BlockTransferService.md#fetchBlockSync) 中的匿名实现
* [RetryingBlockFetchListener](RetryingBlockFetcher.md#RetryingBlockFetchListener)
