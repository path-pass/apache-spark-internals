# SerializerManager { #serializermanager }

`SerializerManager` 用于为 shuffle 数据块[选择 Serializer](#getSerializer)。

## 创建实例 { #creating-instance }

创建 `SerializerManager` 需要以下参数：

* [默认 Serializer](#defaultSerializer)
* <span id="conf"> [SparkConf](../SparkConf.md)
* <span id="encryptionKey">（可选的）加密密钥（`Option[Array[Byte]]`）

以下情况会创建 `SerializerManager`：

* 使用 `SparkEnv` 工具（为 driver 和 executor）[创建 SparkEnv](../SparkEnv.md#create) 时

## <span id="canUseKryo"> Kryo 兼容类型 { #kryo-compatible-types }

**Kryo 兼容类型** 包括以下基本类型、这些基本类型的 `Array` 以及 `String`：

* `Boolean`
* `Byte`
* `Char`
* `Double`
* `Float`
* `Int`
* `Long`
* `Null`
* `Short`

## <span id="defaultSerializer"> 默认 Serializer { #default-serializer }

[创建](#creating-instance) `SerializerManager` 时会传入一个 [Serializer](Serializer.md)，它由配置属性 [spark.serializer](../configuration-properties.md#spark.serializer) 决定。

从 `SerializerManager` 获取 [Serializer](#getSerializer) 时，会使用该 `Serializer`。

!!! tip
    为 [SparkEnv](../SparkEnv.md#logging) 启用 `DEBUG` 日志级别，即可在日志中看到所选的 `Serializer`。

    ```text
    Using serializer: [serializer]
    ```

## <span id="SparkEnv"> 访问 SerializerManager { #accessing-serializermanager }

在 driver 和 executor 上，可以通过 [SparkEnv](../SparkEnv.md#serializerManager) 获取 `SerializerManager`。

```scala
import org.apache.spark.SparkEnv
SparkEnv.get.serializerManager
```

## <span id="kryoSerializer"> KryoSerializer { #kryoserializer }

[创建](#creating-instance) `SerializerManager` 时，它会创建一个 [KryoSerializer](KryoSerializer.md)。

如果给定键和值的类型都是 [Kryo 兼容的](#canUseKryo)，会把 `KryoSerializer` 用作[序列化器](#getSerializer)。

## <span id="getSerializer"> 选择 Serializer { #selecting-serializer }

```scala
getSerializer(
  ct: ClassTag[_],
  autoPick: Boolean): Serializer
getSerializer(
  keyClassTag: ClassTag[_],
  valueClassTag: ClassTag[_]): Serializer
```

如果给定的 `ClassTag` 是 [Kryo 兼容的](#canUseKryo)，且 `autoPick` 标志为 `true`，`getSerializer` 返回 [KryoSerializer](#kryoSerializer)；否则返回[默认 Serializer](#defaultSerializer)。

除 Spark Streaming 的 `StreamBlockId` 之外，所有 [BlockId](../storage/BlockId.md) 的 `autoPick` 标志都是 `true`。

以下情况会使用（带 `autoPick` 标志的）`getSerializer`：

* 调用 `SerializerManager` 的 [dataSerializeStream](#dataSerializeStream)、[dataSerializeWithExplicitClassTag](#dataSerializeWithExplicitClassTag) 和 [dataDeserializeStream](#dataDeserializeStream) 时
* 从（[MemoryStore](../storage/MemoryStore.md) 的）`SerializedValuesHolder` 获取 `SerializationStream` 时

以下情况会使用（只带键和值的 `ClassTag` 的）`getSerializer`：

* 从 `ShuffledRDD` 获取[依赖](../rdd/ShuffledRDD.md#getDependencies)时

## <span id="dataSerializeStream"> dataSerializeStream { #dataserializestream }

```scala
dataSerializeStream[T: ClassTag](
  blockId: BlockId,
  outputStream: OutputStream,
  values: Iterator[T]): Unit
```

`dataSerializeStream`……FIXME

以下情况会使用 `dataSerializeStream`：

* 调用 `BlockManager` 的 [doPutIterator](../storage/BlockManager.md#doPutIterator) 和 [dropFromMemory](../storage/BlockManager.md#dropFromMemory) 时

## <span id="dataSerializeWithExplicitClassTag"> dataSerializeWithExplicitClassTag { #dataserializewithexplicitclasstag }

```scala
dataSerializeWithExplicitClassTag(
  blockId: BlockId,
  values: Iterator[_],
  classTag: ClassTag[_]): ChunkedByteBuffer
```

`dataSerializeWithExplicitClassTag`……FIXME

以下情况会使用 `dataSerializeWithExplicitClassTag`：

* 调用 `BlockManager` 的 [doGetLocalBytes](../storage/BlockManager.md#doGetLocalBytes) 时
* 调用 `SerializerManager` 的 [dataSerialize](#dataSerialize) 时

## <span id="dataDeserializeStream"> dataDeserializeStream { #datadeserializestream }

```scala
dataDeserializeStream[T](
  blockId: BlockId,
  inputStream: InputStream)
  (classTag: ClassTag[T]): Iterator[T]
```

`dataDeserializeStream`……FIXME

以下情况会使用 `dataDeserializeStream`：

* 调用 `BlockStoreUpdater` 的 [saveDeserializedValuesToMemoryStore](../storage/BlockStoreUpdater.md#saveDeserializedValuesToMemoryStore) 时
* 调用 `BlockManager` 的 [getLocalValues](../storage/BlockManager.md#getLocalValues) 和 [getRemoteValues](../storage/BlockManager.md#getRemoteValues) 时
* 调用 `MemoryStore` 的 [putIteratorAsBytes](../storage/MemoryStore.md#putIteratorAsBytes) 后，从 `PartiallySerializedBlock` 获取 `PartiallyUnrolledIterator` 时
