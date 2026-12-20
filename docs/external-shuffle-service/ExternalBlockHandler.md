# ExternalBlockHandler { #externalblockhandler }

`ExternalBlockHandler` 是一个 `RpcHandler`。

## 创建实例 { #creating-instance }

创建 `ExternalBlockHandler` 需要以下参数：

* <span id="conf"> [TransportConf](../network/TransportConf.md)
* [已注册 Executor 信息文件](#registeredExecutorFile)

`ExternalBlockHandler` 会创建以下对象：

* [ShuffleMetrics](#metrics)
* [OneForOneStreamManager](#streamManager)
* [ExternalShuffleBlockResolver](#blockManager)

以下情况会创建 `ExternalBlockHandler`：

* 从 `ExternalShuffleService` 获取 [ExternalBlockHandler](ExternalShuffleService.md#newShuffleBlockHandler) 时
* 调用 `YarnShuffleService` 的 `serviceInit` 时

## <span id="streamManager"> OneForOneStreamManager { #oneforonestreammanager }

`ExternalBlockHandler` 在[创建](#creating-instance)时可以接收一个 `OneForOneStreamManager`，也可以自己创建一个。

## <span id="blockManager"><span id="getBlockResolver"><span id="ExternalShuffleBlockResolver"> ExternalShuffleBlockResolver { #externalshuffleblockresolver }

`ExternalBlockHandler` 在[创建](#creating-instance)时可以接收一个 [ExternalShuffleBlockResolver](ExternalShuffleBlockResolver.md)，也可以自己创建一个。

`ExternalShuffleBlockResolver` 用于以下场合：

* 请求 `ExternalBlockHandler` [处理 RegisterExecutor 消息](#RegisterExecutor)时，使用 [registerExecutor](ExternalShuffleBlockResolver.md#registerExecutor)
* 请求 `ExternalBlockHandler` [处理 RemoveBlocks 消息](#RemoveBlocks)时，使用 [removeBlocks](ExternalShuffleBlockResolver.md#removeBlocks)
* 请求 `ExternalBlockHandler` [处理 GetLocalDirsForExecutors 消息](#GetLocalDirsForExecutors)时，使用 [getLocalDirs](ExternalShuffleBlockResolver.md#getLocalDirs)
* 调用 `ExternalBlockHandler` 的 [applicationRemoved](#applicationRemoved) 时，使用 [applicationRemoved](ExternalShuffleBlockResolver.md#applicationRemoved)
* 调用 `ExternalBlockHandler` 的 [executorRemoved](#executorRemoved) 时，使用 [executorRemoved](ExternalShuffleBlockResolver.md#executorRemoved)
* 调用 `ExternalBlockHandler` 的 [reregisterExecutor](#reregisterExecutor) 时，使用 [registerExecutor](ExternalShuffleBlockResolver.md#registerExecutor)

`ExternalShuffleBlockResolver` 还用于以下场合：

* `ManagedBufferIterator` 使用 [getBlockData](ExternalShuffleBlockResolver.md#getBlockData) 和 [getRddBlockData](ExternalShuffleBlockResolver.md#getRddBlockData)
* `ShuffleManagedBufferIterator` 使用 [getBlockData](ExternalShuffleBlockResolver.md#getBlockData) 和 [getContinuousBlocksData](ExternalShuffleBlockResolver.md#getContinuousBlocksData)

关闭 [ExternalBlockHandler](#close) 时，会[关闭](ExternalShuffleBlockResolver.md#registerExecutor) `ExternalShuffleBlockResolver`。

## <span id="registeredExecutorFile"> 已注册 Executor 信息文件 { #registered-executors-file }

[创建](#creating-instance) `ExternalBlockHandler` 时，可以传入一个 Java [File]({{ java.api }}/java/io/File.html) 对象（或 `null`）。

这个文件只用于创建 [ExternalShuffleBlockResolver](#blockManager)。

## <span id="receive"><span id="handleMessage"><span id="messages"> 消息 { #messages }

### <span id="FetchShuffleBlocks"> FetchShuffleBlocks { #fetchshuffleblocks }

读取一组数据块的请求

以下情况会“发送”（创建）这条消息：

* 调用 `OneForOneBlockFetcher` 的 [createFetchShuffleBlocksMsg](../storage/OneForOneBlockFetcher.md#createFetchShuffleBlocksMsg) 时

收到这条消息时，`ExternalBlockHandler` 请求 [OneForOneStreamManager](#streamManager) 执行 `registerStream`（传入一个 `ShuffleManagedBufferIterator`）。

`ExternalBlockHandler` 会记录如下 TRACE 日志：

```text
Registered streamId [streamId] with [numBlockIds] buffers for client [clientId] from host [remoteAddress]
```

最后，`ExternalBlockHandler` 以一个 `StreamHandle`（包含 `streamId` 和 `numBlockIds`）作为响应。

### <span id="GetLocalDirsForExecutors"> GetLocalDirsForExecutors { #getlocaldirsforexecutors }

### <span id="OpenBlocks"> OpenBlocks { #openblocks }

!!! note
    用于向后兼容，作用类似 [FetchShuffleBlocks](#FetchShuffleBlocks)。

### <span id="RegisterExecutor"> RegisterExecutor { #registerexecutor }

### <span id="RemoveBlocks"> RemoveBlocks { #removeblocks }

## <span id="metrics"> ShuffleMetrics { #shufflemetrics }

## <span id="executorRemoved"> Executor 移除通知 { #executor-removed-notification }

```java
void executorRemoved(
  String executorId,
  String appId)
```

`executorRemoved` 调用 [ExternalShuffleBlockResolver](#blockManager) 的 [executorRemoved](ExternalShuffleBlockResolver.md#executorRemoved)。

以下情况会使用 `executorRemoved`：

* 调用 `ExternalShuffleService` 的 [executorRemoved](ExternalShuffleService.md#executorRemoved) 时

## <span id="applicationRemoved"> 应用程序结束通知 { #application-finished-notification }

```java
void applicationRemoved(
  String appId,
  boolean cleanupLocalDirs)
```

`applicationRemoved` 调用 [ExternalShuffleBlockResolver](#blockManager) 的 [applicationRemoved](ExternalShuffleBlockResolver.md#applicationRemoved)。

以下情况会使用 `applicationRemoved`：

* 调用 `ExternalShuffleService` 的 [applicationRemoved](ExternalShuffleService.md#applicationRemoved) 时
* 调用 `YarnShuffleService`（Spark on YARN）的 `stopApplication` 时

## 日志 { #logging }

为 `org.apache.spark.network.shuffle.ExternalBlockHandler` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.network.shuffle.ExternalBlockHandler=ALL
```

参见[日志](../spark-logging.md)。
