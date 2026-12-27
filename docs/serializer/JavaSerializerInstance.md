# JavaSerializerInstance { #javaserializerinstance }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`JavaSerializerInstance` 是使用 Java 内置序列化机制的 [SerializerInstance](SerializerInstance.md)。

## 创建实例 { #creating-instance }

创建 `JavaSerializerInstance` 需要以下参数：

* <span id="counterReset"> `counterReset`：由配置属性 `spark.serializer.objectStreamReset` 指定（默认值：`100`）
* <span id="extraDebugInfo"> `extraDebugInfo` 标志：由配置属性 `spark.serializer.extraDebugInfo` 指定（默认值：`true`）
* <span id="defaultClassLoader"> 默认的 `ClassLoader`

调用 `JavaSerializer` 的 `newInstance` 时，会创建 `JavaSerializerInstance`。如果没有为 `JavaSerializer` 设置默认类加载器，则使用当前线程的上下文类加载器。

`NettyRpcEnvFactory` 创建 [NettyRpcEnv](../rpc/NettyRpcEnv.md) 时，也会通过 `JavaSerializer` 得到一个 `JavaSerializerInstance`，供 RPC 通信使用。

## 序列化对象 { #serialize }

```scala
serialize[T: ClassTag](
  t: T): ByteBuffer
```

`serialize` 是 [SerializerInstance](SerializerInstance.md#serialize) 抽象的一部分。

`serialize` 在内存缓冲区上打开一个[序列化流](#serializeStream)，写入给定对象后关闭该流，并返回缓冲区中的内容。

## 反序列化对象 { #deserialize }

```scala
deserialize[T: ClassTag](
  bytes: ByteBuffer): T
deserialize[T: ClassTag](
  bytes: ByteBuffer,
  loader: ClassLoader): T
```

`deserialize` 是 [SerializerInstance](SerializerInstance.md#deserialize) 抽象的一部分。

`deserialize` 在给定的字节上打开一个[反序列化流](#deserializeStream)，并从中读取一个对象。

## 创建序列化流 { #serializeStream }

```scala
serializeStream(
  s: OutputStream): SerializationStream
```

`serializeStream` 是 [SerializerInstance](SerializerInstance.md#serializeStream) 抽象的一部分。

`serializeStream` 使用 [counterReset](#counterReset) 和 [extraDebugInfo](#extraDebugInfo) 创建一个 `JavaSerializationStream`。

## 创建反序列化流 { #deserializeStream }

```scala
deserializeStream(
  s: InputStream): DeserializationStream
deserializeStream(
  s: InputStream,
  loader: ClassLoader): DeserializationStream
```

只有一个参数的 `deserializeStream` 是 [SerializerInstance](SerializerInstance.md#deserializeStream) 抽象的一部分。

`deserializeStream` 创建一个 `JavaDeserializationStream`，用给定的 `loader` 加载类；没有给定时，使用[默认的 ClassLoader](#defaultClassLoader)。
