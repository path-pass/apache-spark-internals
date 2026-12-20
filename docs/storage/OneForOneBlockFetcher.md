# OneForOneBlockFetcher { #oneforoneblockfetcher }

## 创建实例 { #creating-instance }

创建 `OneForOneBlockFetcher` 需要以下参数：

* <span id="client"> `TransportClient`
* <span id="appId"> 应用程序 ID
* <span id="execId"> Executor ID
* <span id="blockIds"> 数据块 ID（`String[]`）
* <span id="listener"> [BlockFetchingListener](../core/BlockFetchingListener.md)
* <span id="transportConf"> [TransportConf](../network/TransportConf.md)
* <span id="downloadFileManager"> [DownloadFileManager](../shuffle/DownloadFileManager.md)

以下情况会创建 `OneForOneBlockFetcher`：

* 请求 `NettyBlockTransferService` [拉取数据块](NettyBlockTransferService.md#fetchBlocks)时
* 请求 `ExternalBlockStoreClient` [拉取数据块](ExternalBlockStoreClient.md#fetchBlocks)时

## <span id="createFetchShuffleBlocksMsg"> createFetchShuffleBlocksMsg { #createfetchshuffleblocksmsg }

```java
FetchShuffleBlocks createFetchShuffleBlocksMsg(
  String appId,
  String execId,
  String[] blockIds)
```

`createFetchShuffleBlocksMsg`……FIXME

## <span id="start"> 启动 { #starting }

```java
void start()
```

`start` 请求 [TransportClient](#client) 通过 `sendRpc` 发送 [BlockTransferMessage](#message)

`start`……FIXME

以下情况会使用 `start`：

* 调用 `ExternalBlockStoreClient` 的 [fetchBlocks](ExternalBlockStoreClient.md#fetchBlocks) 时
* 调用 `NettyBlockTransferService` 的 [fetchBlocks](NettyBlockTransferService.md#fetchBlocks) 时

## 日志 { #logging }

为 `org.apache.spark.network.shuffle.OneForOneBlockFetcher` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.network.shuffle.OneForOneBlockFetcher=ALL
```

参见[日志](../spark-logging.md)。
