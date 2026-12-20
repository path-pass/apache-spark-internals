# BlockManagerSlaveEndpoint { #blockmanagerslaveendpoint }

**BlockManagerSlaveEndpoint** 是用于 [BlockManager](BlockManager.md#slaveEndpoint) 的 [ThreadSafeRpcEndpoint](../rpc/RpcEndpoint.md#ThreadSafeRpcEndpoint)。

## 创建实例 { #creating-instance }

创建 BlockManagerSlaveEndpoint 需要以下参数：

* [[rpcEnv]] rpc:RpcEnv.md[]
* [[blockManager]] 所属的 BlockManager.md[]
* [[mapOutputTracker]] scheduler:MapOutputTracker.md[]

BlockManagerSlaveEndpoint 是为 BlockManager.md#slaveEndpoint[BlockManager] 创建的，并以名称 *BlockManagerEndpoint[ID]* 注册。

== [[messages]] 消息

=== [[GetBlockStatus]] GetBlockStatus

[source, scala]
----
GetBlockStatus(
  blockId: BlockId,
  askSlaves: Boolean = true)
----

收到该消息时，BlockManagerSlaveEndpoint 按 BlockId.md[] 从 <<blockManager, BlockManager>> 获取 BlockManager.md#getStatus[给定数据块的状态]，并把它发回给发送方。

以下情况会发送该消息……FIXME

=== [[GetMatchingBlockIds]] GetMatchingBlockIds

[source, scala]
----
GetMatchingBlockIds(
  filter: BlockId => Boolean,
  askSlaves: Boolean = true)
----

收到该消息时，BlockManagerSlaveEndpoint 请求 <<blockManager, BlockManager>> storage:BlockManager.md#getMatchingBlockIds[按给定过滤器查找现有数据块的 ID]，并把它们发回给发送方。

以下情况会发送该消息……FIXME

=== [[RemoveBlock]] RemoveBlock

[source, scala]
----
RemoveBlock(
  blockId: BlockId)
----

收到该消息时，BlockManagerSlaveEndpoint 会记录如下 DEBUG 日志：

[source,plaintext]
----
removing block [blockId]
----

然后，BlockManagerSlaveEndpoint <<removeBlock, 请求 BlockManager 移除数据块 `blockId`>>。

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

=== [[RemoveBroadcast]] RemoveBroadcast

[source, scala]
----
RemoveBroadcast(
  broadcastId: Long,
  removeFromDriver: Boolean = true)
----

收到该消息时，BlockManagerSlaveEndpoint 会记录如下 DEBUG 日志：

[source,plaintext]
----
removing broadcast [broadcastId]
----

然后，它<<removeBroadcast, 请求 BlockManager 移除广播变量 `broadcastId`>>。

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

=== [[RemoveRdd]] RemoveRdd

[source, scala]
----
RemoveRdd(
  rddId: Int)
----

收到该消息时，BlockManagerSlaveEndpoint 会记录如下 DEBUG 日志：

```
removing RDD [rddId]
```

然后，它<<removeRdd, 请求 BlockManager 移除 RDD `rddId`>>。

NOTE: `RemoveRdd` 消息在独立线程上处理。参见 <<asyncThreadPool, BlockManagerSlaveEndpoint 线程池>>。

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

=== [[RemoveShuffle]] RemoveShuffle

[source, scala]
----
RemoveShuffle(
  shuffleId: Int)
----

收到该消息时，BlockManagerSlaveEndpoint 会记录如下 DEBUG 日志：

```
removing shuffle [shuffleId]
```

如果创建该 RPC 端点时传入了 scheduler:MapOutputTracker.md[MapOutputTracker]，BlockManagerSlaveEndpoint 会 scheduler:MapOutputTracker.md#unregisterShuffle[请求 MapOutputTracker 注销 shuffle `shuffleId`]。

然后，它 shuffle:ShuffleManager.md#unregisterShuffle[请求 ShuffleManager 注销 shuffle `shuffleId`]。

NOTE: `RemoveShuffle` 消息在独立线程上处理。参见 <<asyncThreadPool, BlockManagerSlaveEndpoint 线程池>>。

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

请求 BlockManagerMaster.md#removeShuffle[BlockManagerMaster] 和 storage:BlockManagerMasterEndpoint.md#removeShuffle[BlockManagerMasterEndpoint] 移除某个 shuffle 的所有数据块时，会发送该消息。

=== [[ReplicateBlock]] ReplicateBlock

[source, scala]
----
ReplicateBlock(
  blockId: BlockId,
  replicas: Seq[BlockManagerId],
  maxReplicas: Int)
----

收到该消息时，BlockManagerSlaveEndpoint……FIXME

以下情况会发送该消息……FIXME

=== [[TriggerThreadDump]] TriggerThreadDump

收到该消息时，会从 BlockManagerSlaveEndpoint 获取所有存活线程的线程信息，包括堆栈跟踪和同步信息。

== [[asyncThreadPool]][[asyncExecutionContext]] 线程池 block-manager-slave-async-thread-pool

BlockManagerSlaveEndpoint 使用 {java-javadoc-url}/java/util/concurrent/ThreadPoolExecutor.html[java.util.concurrent.ThreadPoolExecutor] 创建一个最多包含 100 个守护线程的线程池，线程名前缀为 *block-manager-slave-async-thread-pool*。

调用 <<doAsync, doAsync>> 时，BlockManagerSlaveEndpoint 会把该线程池作为 Scala 隐式值使用，以非阻塞的异步方式通信。

请求 BlockManagerSlaveEndpoint <<onStop, 停止>>时，会关闭该线程池。

之所以使用异步线程池，是因为与数据块相关的操作可能耗时较长。为了避免占用 RPC 主线程，会另行创建线程与外部服务通信，并把响应传回客户端。

== [[doAsync]] 内部方法 doAsync

[source,scala]
----
doAsync[T](
  actionMessage: String,
  context: RpcCallContext)(
  body: => T)
----

doAsync 创建一个 Scala Future，异步执行以下操作，即在 <<asyncThreadPool, 线程池>> 的独立线程上执行：

. 把给定的 `actionMessage` 记录为 DEBUG 日志

. 执行给定的 `body`

成功完成时，doAsync 会记录如下 DEBUG 日志，并请求给定的 RpcCallContext 将响应返回给发送方。

[source,plaintext]
----
Done [actionMessage], response is [response]
Sent response: [response] to [senderAddress]
----

失败时，doAsync 会记录如下 ERROR 日志，并请求给定的 RpcCallContext 把失败信息发送给发送方。

[source,plaintext]
----
Error in [actionMessage]
----

请求 BlockManagerSlaveEndpoint 处理 <<RemoveBlock, RemoveBlock>>、<<RemoveRdd, RemoveRdd>>、<<RemoveShuffle, RemoveShuffle>> 和 <<RemoveBroadcast, RemoveBroadcast>> 消息时，会使用 doAsync。

== [[logging]] 日志

为 `org.apache.spark.storage.BlockManagerSlaveEndpoint` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

[source]
----
log4j.logger.org.apache.spark.storage.BlockManagerSlaveEndpoint=ALL
----

参见 spark-logging.md[日志]。
