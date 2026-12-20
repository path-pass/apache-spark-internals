# KryoSerializerInstance { #kryoserializerinstance }

`KryoSerializerInstance` 是一种 [SerializerInstance](SerializerInstance.md)。

## 创建实例 { #creating-instance }

创建 `KryoSerializerInstance` 需要以下参数：

* <span id="ks"> [KryoSerializer](KryoSerializer.md)
* <span id="useUnsafe"> `useUnsafe` 标志
* <span id="usePool"> `usePool` 标志

以下情况会创建 `KryoSerializerInstance`：

* 从 `KryoSerializer` 获取[新的 SerializerInstance](KryoSerializer.md#newInstance) 时

## <span id="output"> Output { #output }

`KryoSerializerInstance` 惰性地（按需且只一次）创建 Kryo 的 `Output`。

`KryoSerializerInstance` 调用 [KryoSerializer](#ks) 的 [newKryoOutput](KryoSerializer.md#newKryoOutput)。

[序列化](#serialize)时会使用 `output`。

## <span id="serialize"> serialize { #serialize }

```scala
serialize[T: ClassTag](
  t: T): ByteBuffer
```

`serialize` 是 [SerializerInstance](SerializerInstance.md#serialize) 抽象的一部分。

`serialize`……FIXME

## <span id="deserialize"> deserialize { #deserialize }

```scala
deserialize[T: ClassTag](
  bytes: ByteBuffer): T
```

`deserialize` 是 [SerializerInstance](SerializerInstance.md#deserialize) 抽象的一部分。

`deserialize`……FIXME

## <span id="releaseKryo"> 释放 Kryo 实例 { #releasing-kryo-instance }

```scala
releaseKryo(
  kryo: Kryo): Unit
```

`releaseKryo`……FIXME

以下情况会使用 `releaseKryo`：

* 调用 `KryoSerializationStream` 的 `close` 时
* 调用 `KryoDeserializationStream` 的 `close` 时
* 调用 `KryoSerializerInstance` 的 [serialize](#serialize) 和 [deserialize](#deserialize)（以及 [getAutoReset](#getAutoReset)）时

## <span id="getAutoReset"> getAutoReset { #getautoreset }

```scala
getAutoReset(): Boolean
```

`getAutoReset` 使用 [Java 反射]({{ java.api }}/java/lang/reflect/package-summary.html)访问 `Kryo` 类的 `autoReset` 字段的值。

以下情况会使用 `getAutoReset`：

* 从 `KryoSerializer` 获取 [supportsRelocationOfSerializedObjects](KryoSerializer.md#supportsRelocationOfSerializedObjects) 标志时
