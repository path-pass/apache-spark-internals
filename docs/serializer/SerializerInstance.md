# SerializerInstance { #serializerinstance }

`SerializerInstance` 是[序列化器实例](#implementations)的[抽象](#contract)，同一时间只供一个线程使用。

## 契约 { #contract }

### <span id="deserialize">（从 ByteBuffer）反序列化 { #deserializing-from-bytebuffer }

```scala
deserialize[T: ClassTag](
  bytes: ByteBuffer): T
deserialize[T: ClassTag](
  bytes: ByteBuffer,
  loader: ClassLoader): T
```

以下情况会使用：

* 调用 `TaskRunner` 的 [run](../executor/TaskRunner.md#run) 时
* 调用 `ResultTask` 的 [run](../scheduler/ResultTask.md#runTask) 时
* 调用 `ShuffleMapTask` 的 [run](../scheduler/ShuffleMapTask.md#runTask) 时
* 调用 `TaskResultGetter` 的 [enqueueFailedTask](../scheduler/TaskResultGetter.md#enqueueFailedTask) 时
* _其他_

### <span id="deserializeStream">（从 InputStream）反序列化 { #deserializing-from-inputstream }

```scala
deserializeStream(
  s: InputStream): DeserializationStream
```

### <span id="serialize"> 序列化（为 ByteBuffer） { #serializing-to-bytebuffer }

```scala
serialize[T: ClassTag](
  t: T): ByteBuffer
```

### <span id="serializeStream"> 序列化（到 OutputStream） { #serializing-to-outputstream }

```scala
serializeStream(
  s: OutputStream): SerializationStream
```

## 实现 { #implementations }

* [JavaSerializerInstance](JavaSerializerInstance.md)
* [KryoSerializerInstance](KryoSerializerInstance.md)
* UnsafeRowSerializerInstance ([Spark SQL]({{ book.spark_sql }}/UnsafeRowSerializerInstance))
