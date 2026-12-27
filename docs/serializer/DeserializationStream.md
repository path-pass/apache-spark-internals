# DeserializationStream

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页中方法的说明和使用场合由中文版根据 Spark 4.2.0 源码补写。

*DeserializationStream* 是用于读取序列化对象的流的抽象。

## readObject 方法 { #readObject }

```scala
readObject[T: ClassTag](): T
```

readObject 从流中读取一个对象。它是抽象方法，由具体的流（例如 `JavaDeserializationStream` 和 `KryoDeserializationStream`）实现。

!!! note

    本页描述的是默认实现。Spark SQL 的 `UnsafeRowSerializer` 用于 shuffle，其流的行为不同：readObject 和 asIterator 不受支持（抛出异常），asKeyValueIterator 直接读取行数据。

以下情况会使用 readObject：

* 调用 `DeserializationStream` 的 [readKey](#readKey)、[readValue](#readValue) 和 [asIterator](#asIterator) 时
* 请求 [JavaSerializerInstance](JavaSerializerInstance.md#deserialize) 反序列化对象时
* 从检查点目录读取分区器时（`ReliableCheckpointRDD`）
* 使用非 `JavaSerializer` 的序列化器，反序列化 `RangePartitioner` 的分区边界或 `ParallelCollectionPartition` 的元素时
* [TorrentBroadcast](../broadcast-variables/TorrentBroadcast.md) 从数据块还原广播变量的值时（`unBlockifyObject`）
* Spark Standalone 的 master 从文件恢复状态时（`FileSystemPersistenceEngine`）
* 使用 `SerializerHelper` 工具执行 `deserializeFromChunkedBuffer` 时

## readKey 方法 { #readKey }

```scala
readKey[T: ClassTag](): T
```

readKey [读取](#readObject)表示键值记录中键的对象。

以下情况会使用 readKey：

* 调用 `DeserializationStream` 的 [asKeyValueIterator](#asKeyValueIterator) 时
* [ExternalSorter](../shuffle/ExternalSorter.md) 从溢写文件中读取下一条记录时

## readValue 方法 { #readValue }

```scala
readValue[T: ClassTag](): T
```

readValue [读取](#readObject)表示键值记录中值的对象。

使用 readValue 的场合与 [readKey](#readKey) 相同。

## asIterator 方法 { #asIterator }

```scala
asIterator: Iterator[Any]
```

asIterator 返回一个迭代器，每次[读取一个对象](#readObject)，遇到 `EOFException` 时结束并关闭该流。

读取会消耗输入源中的数据，因此 asIterator 只能调用一次。

以下情况会使用 asIterator：

* 调用 `SerializerManager` 的 [dataDeserializeStream](SerializerManager.md#dataDeserializeStream) 时
* 从检查点文件读取分区时（`ReliableCheckpointRDD`）

## asKeyValueIterator 方法 { #asKeyValueIterator }

```scala
asKeyValueIterator: Iterator[(Any, Any)]
```

asKeyValueIterator 返回一个键值对迭代器，每次依次[读取键](#readKey)和[读取值](#readValue)，遇到 `EOFException` 时结束并关闭该流。

与 [asIterator](#asIterator) 一样，asKeyValueIterator 只能调用一次。

以下情况会使用 asKeyValueIterator：

* 请求 [BlockStoreShuffleReader](../shuffle/BlockStoreShuffleReader.md) 从拉取到的 shuffle 数据块中读取键值对时
* [ExternalAppendOnlyMap](../shuffle/ExternalAppendOnlyMap.md) 读取溢写到磁盘的数据时
