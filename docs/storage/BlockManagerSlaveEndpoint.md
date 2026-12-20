# BlockManagerSlaveEndpoint { #blockmanagerslaveendpoint }

**BlockManagerSlaveEndpoint** 是用于 [BlockManager](BlockManager.md#slaveEndpoint) 的 [ThreadSafeRpcEndpoint](../rpc/RpcEndpoint.md#ThreadSafeRpcEndpoint)。

## 创建实例 { #creating-instance }

创建 BlockManagerSlaveEndpoint 需要以下参数：

* <span id="rpcEnv"></span> [RpcEnv](../rpc/RpcEnv.md)
* <span id="blockManager"></span> 所属的 [BlockManager](BlockManager.md)
* <span id="mapOutputTracker"></span> [MapOutputTracker](../scheduler/MapOutputTracker.md)

BlockManagerSlaveEndpoint 是为 [BlockManager](BlockManager.md#slaveEndpoint) 创建的，并以名称 *BlockManagerEndpoint[ID]* 注册。

## 消息 { #messages }

### GetBlockStatus { #GetBlockStatus }

```scala
GetBlockStatus(
  blockId: BlockId,
  askSlaves: Boolean = true)
```

收到该消息时，BlockManagerSlaveEndpoint 按 [BlockId](BlockId.md) 从 [BlockManager](#blockManager) 获取[给定数据块的状态](BlockManager.md#getStatus)，并把它发回给发送方。

以下情况会发送该消息……FIXME

### GetMatchingBlockIds { #GetMatchingBlockIds }

```scala
GetMatchingBlockIds(
  filter: BlockId => Boolean,
  askSlaves: Boolean = true)
```

收到该消息时，BlockManagerSlaveEndpoint 请求 [BlockManager](#blockManager) [按给定过滤器查找现有数据块的 ID](BlockManager.md#getMatchingBlockIds)，并把它们发回给发送方。

以下情况会发送该消息……FIXME

### RemoveBlock { #RemoveBlock }

```scala
RemoveBlock(
  blockId: BlockId)
```

收到该消息时，BlockManagerSlaveEndpoint 会记录如下 DEBUG 日志：

```text
removing block [blockId]
```

然后，BlockManagerSlaveEndpoint 请求 BlockManager 移除数据块 `blockId`。

计算成功时，会记录如下 DEBUG 日志：

```
Done removing block [blockId], response is [response]
```

随后返回响应 `true`，并记录如下 DEBUG 日志：

```
Sent response: true to [senderAddress]
```

失败时，会记录如下 ERROR 日志及堆栈跟踪。

```
Error in removing block [blockId]
```

### RemoveBroadcast { #RemoveBroadcast }

```scala
RemoveBroadcast(
  broadcastId: Long,
  removeFromDriver: Boolean = true)
```

收到该消息时，BlockManagerSlaveEndpoint 会记录如下 DEBUG 日志：

```text
removing broadcast [broadcastId]
```

然后，它请求 BlockManager 移除广播变量 `broadcastId`。

计算成功时，会记录如下 DEBUG 日志：

```
Done removing broadcast [broadcastId], response is [response]
```

随后返回结果，并记录如下 DEBUG 日志：

```
Sent response: [response] to [senderAddress]
```

失败时，会记录如下 ERROR 日志及堆栈跟踪。

```
Error in removing broadcast [broadcastId]
```

### RemoveRdd { #RemoveRdd }

```scala
RemoveRdd(
  rddId: Int)
```

收到该消息时，BlockManagerSlaveEndpoint 会记录如下 DEBUG 日志：

```
removing RDD [rddId]
```

然后，它请求 BlockManager 移除 RDD `rddId`。

!!! note

    `RemoveRdd` 消息在独立线程上处理。参见 [BlockManagerSlaveEndpoint 线程池](#asyncThreadPool)。

计算成功时，会记录如下 DEBUG 日志：

```
Done removing RDD [rddId], response is [response]
```

随后返回已移除的数据块数量，并记录如下 DEBUG 日志：

```
Sent response: [#blocks] to [senderAddress]
```

失败时，会记录如下 ERROR 日志及堆栈跟踪。

```
Error in removing RDD [rddId]
```

### RemoveShuffle { #RemoveShuffle }

```scala
RemoveShuffle(
  shuffleId: Int)
```

收到该消息时，BlockManagerSlaveEndpoint 会记录如下 DEBUG 日志：

```
removing shuffle [shuffleId]
```

如果创建该 RPC 端点时传入了 [MapOutputTracker](../scheduler/MapOutputTracker.md)，BlockManagerSlaveEndpoint 会[请求 MapOutputTracker 注销 shuffle `shuffleId`](../scheduler/MapOutputTracker.md#unregisterShuffle)。

然后，它[请求 ShuffleManager 注销 shuffle `shuffleId`](../shuffle/ShuffleManager.md#unregisterShuffle)。

!!! note

    `RemoveShuffle` 消息在独立线程上处理。参见 [BlockManagerSlaveEndpoint 线程池](#asyncThreadPool)。

计算成功时，会记录如下 DEBUG 日志：

```
Done removing shuffle [shuffleId], response is [response]
```

随后返回结果，并记录如下 DEBUG 日志：

```
Sent response: [response] to [senderAddress]
```

失败时，会记录如下 ERROR 日志及堆栈跟踪。

```
Error in removing shuffle [shuffleId]
```

请求 [BlockManagerMaster](BlockManagerMaster.md) 和 [BlockManagerMasterEndpoint](BlockManagerMasterEndpoint.md#removeShuffle) 移除某个 shuffle 的所有数据块时，会发送该消息。

### ReplicateBlock { #ReplicateBlock }

```scala
ReplicateBlock(
  blockId: BlockId,
  replicas: Seq[BlockManagerId],
  maxReplicas: Int)
```

收到该消息时，BlockManagerSlaveEndpoint……FIXME

以下情况会发送该消息……FIXME

### TriggerThreadDump { #TriggerThreadDump }

收到该消息时，会从 BlockManagerSlaveEndpoint 获取所有存活线程的线程信息，包括堆栈跟踪和同步信息。

## <span id="asyncExecutionContext"></span>线程池 block-manager-slave-async-thread-pool { #asyncThreadPool }

BlockManagerSlaveEndpoint 使用 [java.util.concurrent.ThreadPoolExecutor]({{ java.api }}/java/util/concurrent/ThreadPoolExecutor.html) 创建一个最多包含 100 个守护线程的线程池，线程名前缀为 *block-manager-slave-async-thread-pool*。

调用 [doAsync](#doAsync) 时，BlockManagerSlaveEndpoint 会把该线程池作为 Scala 隐式值使用，以非阻塞的异步方式通信。

请求 BlockManagerSlaveEndpoint 停止时，会关闭该线程池。

之所以使用异步线程池，是因为与数据块相关的操作可能耗时较长。为了避免占用 RPC 主线程，会另行创建线程与外部服务通信，并把响应传回客户端。

## 内部方法 doAsync { #doAsync }

```scala
doAsync[T](
  actionMessage: String,
  context: RpcCallContext)(
  body: => T)
```

doAsync 创建一个 Scala Future，异步执行以下操作，即在[线程池](#asyncThreadPool)的独立线程上执行：

1. 把给定的 `actionMessage` 记录为 DEBUG 日志

1. 执行给定的 `body`

成功完成时，doAsync 会记录如下 DEBUG 日志，并请求给定的 RpcCallContext 将响应返回给发送方。

```text
Done [actionMessage], response is [response]
Sent response: [response] to [senderAddress]
```

失败时，doAsync 会记录如下 ERROR 日志，并请求给定的 RpcCallContext 把失败信息发送给发送方。

```text
Error in [actionMessage]
```

请求 BlockManagerSlaveEndpoint 处理 [RemoveBlock](#RemoveBlock)、[RemoveRdd](#RemoveRdd)、[RemoveShuffle](#RemoveShuffle) 和 [RemoveBroadcast](#RemoveBroadcast) 消息时，会使用 doAsync。

## 日志 { #logging }

为 `org.apache.spark.storage.BlockManagerSlaveEndpoint` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```
log4j.logger.org.apache.spark.storage.BlockManagerSlaveEndpoint=ALL
```

参见[日志](../spark-logging.md)。
