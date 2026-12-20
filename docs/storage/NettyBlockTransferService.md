# NettyBlockTransferService { #nettyblocktransferservice }

`NettyBlockTransferService` 是一种 [BlockTransferService](BlockTransferService.md)，使用 Netty [上传](#uploadBlock)和[拉取](#fetchBlocks)数据块。

![NettyBlockTransferService、SparkEnv 与 BlockManager](../images/storage/NettyBlockTransferService.png)

## 创建实例 { #creating-instance }

创建 `NettyBlockTransferService` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="securityManager"> `SecurityManager`
* <span id="bindAddress"> 绑定地址
* <span id="hostName"> 主机名
* <span id="_port"> 端口
* <span id="numCores"> CPU 核数
* <span id="driverEndPointRef"> driver 的 [RpcEndpointRef](../rpc/RpcEndpointRef.md)

以下情况会创建 `NettyBlockTransferService`：

* 使用 `SparkEnv` 工具为 driver 和 executor [创建 SparkEnv](../SparkEnv.md#create-NettyBlockTransferService)，并[创建 BlockManager](../SparkEnv.md#create-BlockManager) 时

## <span id="init"> 初始化 { #initializing }

```scala
init(
  blockDataManager: BlockDataManager): Unit
```

`init` 是 [BlockTransferService](BlockTransferService.md#init) 抽象的一部分。

`init` 用[应用程序 ID](../SparkConf.md#getAppId)、一个 `JavaSerializer` 和给定的 [BlockDataManager](BlockDataManager.md) 创建一个 [NettyBlockRpcServer](NettyBlockRpcServer.md)。

`init` 用刚创建的 `NettyBlockRpcServer` 创建一个 [TransportContext](../network/TransportContext.md)，并从中获取一个 [TransportClientFactory](../network/TransportContext.md#createClientFactory)。

`init` 执行 [createServer](#createServer)。

最后，`init` 会记录如下 INFO 日志：

```text
Server created on [hostName]:[port]
```

## <span id="fetchBlocks"> 拉取数据块 { #fetching-blocks }

```scala
fetchBlocks(
  host: String,
  port: Int,
  execId: String,
  blockIds: Array[String],
  listener: BlockFetchingListener,
  tempFileManager: DownloadFileManager): Unit
```

`fetchBlocks` 会记录如下 TRACE 日志：

```text
Fetch blocks from [host]:[port] (executor id [execId])
```

`fetchBlocks` 从 [TransportConf](#transportConf) 获取 [maxIORetries](../network/TransportConf.md#maxIORetries)。

`fetchBlocks` 创建一个 [BlockTransferStarter](#fetchBlocks-BlockTransferStarter)。

如果 `maxIORetries` 大于零，`fetchBlocks` 用 `BlockFetchStarter`、`blockIds` 和 [BlockFetchingListener](../core/BlockFetchingListener.md) 创建一个 [RetryingBlockFetcher](../core/RetryingBlockFetcher.md)，并[启动它](../core/RetryingBlockFetcher.md#start)。

否则，`fetchBlocks` 以 `blockIds` 和 `BlockFetchingListener` 为参数，调用 `BlockFetchStarter` 的 [createAndStart](../core/BlockFetchStarter.md#createAndStart)。

如果出现任何 `Exception`，`fetchBlocks` 会记录如下 ERROR 日志，并[通知](../core/BlockFetchingListener.md#onBlockFetchFailure)给定的 `BlockFetchingListener`。

```text
Exception while beginning fetchBlocks
```

`fetchBlocks` 是 [BlockStoreClient](BlockStoreClient.md#fetchBlocks) 抽象的一部分。

### <span id="fetchBlocks-BlockTransferStarter"> BlockTransferStarter { #blocktransferstarter }

`fetchBlocks` 创建一个 `BlockTransferStarter`。调用其 `createAndStart` 时，`BlockTransferStarter` 会请求 [TransportClientFactory](BlockStoreClient.md#clientFactory) [创建 TransportClient](../network/TransportClientFactory.md#createClient)。

`createAndStart` 创建一个 [OneForOneBlockFetcher](OneForOneBlockFetcher.md)，并调用它的 [start](OneForOneBlockFetcher.md#start)。

### <span id="fetchBlocks-BlockTransferStarter-IOException"> IOException { #ioexception }

如果出现 `IOException`，`createAndStart` 会请求 [driver 的 RpcEndpointRef](#driverEndPointRef) 同步发送带有给定 `execId` 的 `IsExecutorAlive` 消息。

如果 driver 的 `RpcEndpointRef` 回复 `false`，`createAndStart` 会抛出 [ExecutorDeadException](../ExecutorDeadException.md)：

```text
The relative remote executor(Id: [execId]),
which maintains the block data to fetch is dead.
```

否则，`createAndStart` 会重新抛出该 `IOException`。

## <span id="uploadBlock"> 上传数据块 { #uploading-block }

```scala
uploadBlock(
  hostname: String,
  port: Int,
  execId: String,
  blockId: BlockId,
  blockData: ManagedBuffer,
  level: StorageLevel,
  classTag: ClassTag[_]): Future[Unit]
```

`uploadBlock` 是 [BlockTransferService](BlockTransferService.md#uploadBlock) 抽象的一部分。

`uploadBlock` 用给定的 `hostname` 和 `port` 创建一个 `TransportClient`。

`uploadBlock` 使用 `JavaSerializer` 序列化给定的 [StorageLevel](StorageLevel.md) 和 `ClassTag`。

满足以下任一条件时，`uploadBlock` 使用流来传输 shuffle 数据块：

1. 数据块内容（`ManagedBuffer`）的大小超过配置属性 [spark.network.maxRemoteBlockSizeFetchToMem](../configuration-properties.md#spark.network.maxRemoteBlockSizeFetchToMem) 的值
1. 给定的 [BlockId](BlockId.md) 标识的是 shuffle 数据块

对于流传输，`uploadBlock` 调用 `TransportClient` 的 `uploadStream`。否则，`uploadBlock` 请求 `TransportClient` 通过 `sendRpc` 发送 `UploadBlock` 消息。

!!! note
    `UploadBlock` 消息由 [NettyBlockRpcServer](NettyBlockRpcServer.md) 处理。

上传成功时，`uploadBlock` 会记录如下 TRACE 日志：

```text
Successfully uploaded block [blockId] [as stream]
```

上传失败时，`uploadBlock` 会记录如下 ERROR 日志：

```text
Error while uploading block [blockId] [as stream]
```

## 日志 { #logging }

为 `org.apache.spark.network.netty.NettyBlockTransferService` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.network.netty.NettyBlockTransferService=ALL
```

参见[日志](../spark-logging.md)。
