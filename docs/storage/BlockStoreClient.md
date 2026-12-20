# BlockStoreClient { #blockstoreclient }

`BlockStoreClient` 是[数据块客户端](#implementations)的[抽象](#contract)，这些客户端可以[从远程节点拉取数据块](#fetchBlocks)，远程节点可以是 executor 或外部服务。

`BlockStoreClient` 实现了 Java 的 [Closeable]({{ java.api }}/java/io/Closeable.html) 接口。

!!! note
    `BlockStoreClient` 以前叫 `ShuffleClient`（[SPARK-28593](https://issues.apache.org/jira/browse/SPARK-28593)）。

## 契约 { #contract }

### <span id="fetchBlocks"> 拉取数据块 { #fetching-blocks }

```java
void fetchBlocks(
  String host,
  int port,
  String execId,
  String[] blockIds,
  BlockFetchingListener listener,
  DownloadFileManager downloadFileManager)
```

借助 [DownloadFileManager](../shuffle/DownloadFileManager.md) 从远程节点拉取数据块

以下情况会使用：

* 调用 `BlockTransferService` 的 [fetchBlockSync](BlockTransferService.md#fetchBlockSync) 时
* 调用 `ShuffleBlockFetcherIterator` 的 [sendRequest](ShuffleBlockFetcherIterator.md#sendRequest) 时

### <span id="shuffleMetrics"> Shuffle 指标 { #shuffle-metrics }

```java
MetricSet shuffleMetrics()
```

Shuffle 的 `MetricsSet`

默认值：空

以下情况会使用：

* 从 `BlockManager` 获取 [Shuffle 指标源](BlockManager.md#shuffleMetricsSource)时

## 实现 { #implementations }

* [BlockTransferService](BlockTransferService.md)
* [ExternalBlockStoreClient](ExternalBlockStoreClient.md)
