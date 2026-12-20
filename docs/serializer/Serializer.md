# Serializer { #serializer }

`Serializer` 是[序列化器](#implementations)的[抽象](#contract)，用于在 Spark 应用程序中序列化和反序列化[任务](#SparkEnv-closureSerializer)（闭包）和[数据块](#SparkEnv-serializer)。

## 契约 { #contract }

### <span id="newInstance"> 创建新的 SerializerInstance { #creating-new-serializerinstance }

```scala
newInstance(): SerializerInstance
```

创建一个新的 [SerializerInstance](SerializerInstance.md)

以下情况会使用：

* [创建](../scheduler/Task.md#serializedTaskMetrics) `Task` 时（仅用于测试）
* 使用 `SerializerSupport`（Spark SQL）工具执行 `newSerializer` 时
* 调用 `RangePartitioner` 的 [writeObject](../rdd/RangePartitioner.md#writeObject) 和 [readObject](../rdd/RangePartitioner.md#readObject) 时
* 使用 `TorrentBroadcast` 工具执行 [blockifyObject](../broadcast-variables/TorrentBroadcast.md#blockifyObject) 和 [unBlockifyObject](../broadcast-variables/TorrentBroadcast.md#unBlockifyObject) 时
* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run) 时
* 调用 `NettyBlockRpcServer` 的 [deserializeMetadata](../storage/NettyBlockRpcServer.md#deserializeMetadata) 时
* 调用 `NettyBlockTransferService` 的 [uploadBlock](../storage/NettyBlockTransferService.md#uploadBlock) 时
* 请求 `PairRDDFunctions`……FIXME
* 请求 `ParallelCollectionPartition`……FIXME
* 请求 `RDD`……FIXME
* 使用 `ReliableCheckpointRDD` 工具……FIXME
* 请求 `NettyRpcEnvFactory` [创建 RpcEnv](../rpc/NettyRpcEnvFactory.md#create)时
* [创建](../scheduler/DAGScheduler.md#closureSerializer) `DAGScheduler` 时
* _其他_

## 实现 { #implementations }

* `JavaSerializer`
* [KryoSerializer](KryoSerializer.md)
* `UnsafeRowSerializer` ([Spark SQL]({{ book.spark_sql }}/UnsafeRowSerializer))

## 访问 Serializer { #accessing-serializer }

可以通过 [SparkEnv](../SparkEnv.md) 以 [closureSerializer](../SparkEnv.md#closureSerializer) 和 [serializer](../SparkEnv.md#serializer) 的形式获取 `Serializer`。

### <span id="SparkEnv-closureSerializer"> closureSerializer { #closureserializer }

```scala
SparkEnv.get.closureSerializer
```

### <span id="SparkEnv-serializer"> serializer { #serializer_1 }

```scala
SparkEnv.get.serializer
```

## <span id="supportsRelocationOfSerializedObjects"> 序列化对象的重定位要求 { #serialized-objects-relocation-requirements }

```scala
supportsRelocationOfSerializedObjects: Boolean
```

默认情况下，`supportsRelocationOfSerializedObjects` 处于禁用状态（`false`）。

以下情况会使用 `supportsRelocationOfSerializedObjects`：

* 调用 `BlockStoreShuffleReader` 的 [fetchContinuousBlocksInBatch](../shuffle/BlockStoreShuffleReader.md#fetchContinuousBlocksInBatch) 时
* 请求 `SortShuffleManager` [为给定的 ShuffleDependency 创建 ShuffleHandle](../shuffle/SortShuffleManager.md#registerShuffle)（并[检查 SerializedShuffleHandle 的使用条件](../shuffle/SortShuffleManager.md#canUseSerializedShuffle)）时
