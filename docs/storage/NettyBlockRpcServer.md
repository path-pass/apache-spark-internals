# NettyBlockRpcServer { #nettyblockrpcserver }

`NettyBlockRpcServer` 是一种 `RpcHandler`，为 [NettyBlockTransferService](NettyBlockTransferService.md) 处理[消息](#messages)。

![NettyBlockRpcServer 与 NettyBlockTransferService](../images/storage/NettyBlockRpcServer.png)

## 创建实例 { #creating-instance }

创建 `NettyBlockRpcServer` 需要以下参数：

* <span id="appId"> 应用程序 ID
* <span id="serializer"> [Serializer](../serializer/Serializer.md)
* <span id="blockManager"> [BlockDataManager](BlockDataManager.md)

以下情况会创建 `NettyBlockRpcServer`：

* 请求 `NettyBlockTransferService` [初始化](NettyBlockTransferService.md#init)时

## <span id="streamManager"> OneForOneStreamManager { #oneforonestreammanager }

`NettyBlockRpcServer` 使用一个 `OneForOneStreamManager`。

## <span id="receive"> 接收 RPC 消息 { #receiving-rpc-messages }

```scala
receive(
  client: TransportClient,
  rpcMessage: ByteBuffer,
  responseContext: RpcResponseCallback): Unit
```

`receive` 把传入的 RPC 消息从 `ByteBuffer` 反序列化为 `BlockTransferMessage`，并记录如下 TRACE 日志：

```text
Received request: [message]
```

`receive` 处理该消息。

`receive` 是 `RpcHandler` 抽象的一部分。

### <span id="FetchShuffleBlocks"> FetchShuffleBlocks { #fetchshuffleblocks }

`FetchShuffleBlocks` 携带以下内容：

* 应用程序 ID
* Executor ID
* Shuffle ID
* Map ID（`long[]`）
* Reduce ID（`long[][]`）
* `batchFetchEnabled` 标志

收到该消息时，`receive`……FIXME

`receive` 会记录如下 TRACE 日志：

```text
Registered streamId [streamId] with [numBlockIds] buffers
```

最后，`receive` 用一个 `StreamHandle`（包含 `streamId` 和数据块数量）作出响应。该响应会被序列化为 `ByteBuffer`。

以下情况会发送 `FetchShuffleBlocks`：

* 调用 `OneForOneBlockFetcher` 的 [createFetchShuffleBlocksMsgAndBuildBlockIds](../storage/OneForOneBlockFetcher.md#createFetchShuffleBlocksMsgAndBuildBlockIds) 时

### <span id="GetLocalDirsForExecutors"> GetLocalDirsForExecutors { #getlocaldirsforexecutors }

### <span id="OpenBlocks"> OpenBlocks { #openblocks }

`OpenBlocks` 携带以下内容：

* 应用程序 ID
* Executor ID
* 数据块 ID

收到该消息时，`receive`……FIXME

`receive` 会记录如下 TRACE 日志：

```text
Registered streamId [streamId] with [blocksNum] buffers
```

最后，`receive` 用一个 `StreamHandle`（包含 `streamId` 和数据块数量）作出响应。该响应会被序列化为 `ByteBuffer`。

以下情况会发送 `OpenBlocks`：

* 调用 `OneForOneBlockFetcher` 的 [start](../storage/OneForOneBlockFetcher.md#start) 时

### <span id="UploadBlock"> UploadBlock { #uploadblock }

`UploadBlock` 携带以下内容：

* 应用程序 ID
* Executor ID
* 数据块 ID
* 元数据（`byte[]`）
* 数据块内容（`byte[]`）

收到该消息时，`receive` 反序列化 `metadata`，得到所上传数据块的 [StorageLevel](StorageLevel.md) 和 `ClassTag`。

`receive`……FIXME

以下情况会发送 `UploadBlock`：

* 请求 `NettyBlockTransferService` [上传数据块](../storage/NettyBlockTransferService.md#uploadBlock)时

## 日志 { #logging }

为 `org.apache.spark.network.netty.NettyBlockRpcServer` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.network.netty.NettyBlockRpcServer=ALL
```

参见[日志](../spark-logging.md)。
