# SerializationStream { #serializationstream }

`SerializationStream` 是[序列化流](#implementations)的[抽象](#contract)，用于[写出序列化的键值记录](#writeAll)。

## 契约 { #contract }

### <span id="close"> 关闭流 { #closing-stream }

```scala
close(): Unit
```

### <span id="flush"> 刷新流 { #flushing-stream }

```scala
flush(): Unit
```

以下情况会使用：

* 请求 `UnsafeShuffleWriter` [把记录插入 ShuffleExternalSorter](../shuffle/UnsafeShuffleWriter.md#insertRecordIntoSorter)时
* 调用 `DiskBlockObjectWriter` 的 [commitAndGet](../storage/DiskBlockObjectWriter.md#commitAndGet) 时

### <span id="writeObject"> 写出对象 { #writing-out-object }

```scala
writeObject[T: ClassTag](
  t: T): SerializationStream
```

以下情况会使用：

* 调用 `MemoryStore` 的 [putIteratorAsBytes](../storage/MemoryStore.md#putIteratorAsBytes) 时
* 调用 `JavaSerializerInstance` 的 [serialize](JavaSerializerInstance.md#serialize) 时
* （为 [NettyRpcEnv](../rpc/NettyRpcEnv.md)）调用 `RequestMessage` 的 `serialize` 时
* （为 [ParallelCollectionRDD](../rdd/ParallelCollectionRDD.md)）调用 `ParallelCollectionPartition` 的 `writeObject` 时
* 调用 `ReliableRDDCheckpointData` 的 [doCheckpoint](../rdd/ReliableRDDCheckpointData.md#doCheckpoint) 时
* [创建](../broadcast-variables/TorrentBroadcast.md) `TorrentBroadcast`（并调用其 [writeBlocks](../broadcast-variables/TorrentBroadcast.md#writeBlocks)）时
* 调用 `RangePartitioner` 的 [writeObject](../rdd/RangePartitioner.md#writeObject) 时
* 调用 `SerializationStream` 的 [writeKey](#writeKey)、[writeValue](#writeValue) 或 [writeAll](#writeAll) 时
* （为 Spark Standalone 的 `Master`）调用 `FileSystemPersistenceEngine` 的 `serializeIntoFile` 时

## 实现 { #implementations }

* `JavaSerializationStream`
* `KryoSerializationStream`

## <span id="writeAll"> 写出所有记录 { #writing-out-all-records }

```scala
writeAll[T: ClassTag](
  iter: Iterator[T]): SerializationStream
```

`writeAll` 把给定迭代器中的记录[逐个作为对象](#writeObject)写出。

以下情况会使用 `writeAll`：

* 调用 `ReliableCheckpointRDD` 的 [doCheckpoint](../rdd/ReliableCheckpointRDD.md#doCheckpoint) 时
* 调用 `SerializerManager` 的 [dataSerializeStream](SerializerManager.md#dataSerializeStream) 和 [dataSerializeWithExplicitClassTag](SerializerManager.md#dataSerializeWithExplicitClassTag) 时

## <span id="writeKey"> 写出键 { #writing-out-key }

```scala
writeKey[T: ClassTag](
  key: T): SerializationStream
```

[写出](#writeObject)键

以下情况会使用 `writeKey`：

* 请求 `UnsafeShuffleWriter` [把记录插入 ShuffleExternalSorter](../shuffle/UnsafeShuffleWriter.md#insertRecordIntoSorter)时
* 请求 `DiskBlockObjectWriter` [写入记录的键和值](../storage/DiskBlockObjectWriter.md#write)时

## <span id="writeValue"> 写出值 { #writing-out-value }

```scala
writeValue[T: ClassTag](
  value: T): SerializationStream
```

[写出](#writeObject)值

以下情况会使用 `writeValue`：

* 请求 `UnsafeShuffleWriter` [把记录插入 ShuffleExternalSorter](../shuffle/UnsafeShuffleWriter.md#insertRecordIntoSorter)时
* 请求 `DiskBlockObjectWriter` [写入记录的键和值](../storage/DiskBlockObjectWriter.md#write)时
