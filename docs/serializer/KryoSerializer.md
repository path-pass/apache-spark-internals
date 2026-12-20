# KryoSerializer { #kryoserializer }

`KryoSerializer` 是使用 [Kryo 序列化库](https://github.com/EsotericSoftware/kryo)的 [Serializer](Serializer.md)。

## 创建实例 { #creating-instance }

创建 `KryoSerializer` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)

以下情况会创建 `KryoSerializer`：

* [创建](SerializerManager.md#kryoSerializer) `SerializerManager` 时
* 调用 `SparkConf` 的 [registerKryoClasses](../SparkConf.md#registerKryoClasses) 时
* 从 `SerializerSupport`（Spark SQL）获取 [SerializerInstance](SerializerInstance.md) 时

## <span id="useUnsafe"> useUnsafe 标志 { #useunsafe-flag }

`KryoSerializer` 用配置属性 [spark.kryo.unsafe](../configuration-properties.md#spark.kryo.unsafe) 设置 `useUnsafe` 标志，该标志在[创建](#creating-instance) `KryoSerializer` 时初始化。

请求 `KryoSerializer` 创建以下对象时，会使用 `useUnsafe`：

* [KryoSerializerInstance](#newInstance)
* [KryoOutput](#newKryoOutput)

## <span id="newInstance"> 创建新的 SerializerInstance { #creating-new-serializerinstance }

```scala
newInstance(): SerializerInstance
```

`newInstance` 是 [Serializer](Serializer.md#newInstance) 抽象的一部分。

`newInstance` 用该 `KryoSerializer` 以及 [useUnsafe](#useUnsafe) 和 [usePool](#usePool) 标志创建一个 [KryoSerializerInstance](KryoSerializerInstance.md)。

## <span id="newKryoOutput"> newKryoOutput { #newkryooutput }

```scala
newKryoOutput(): KryoOutput
```

`newKryoOutput`……FIXME

以下情况会使用 `newKryoOutput`：

* 从 `KryoSerializerInstance` 获取 [output](KryoSerializerInstance.md#output) 时

## <span id="newKryo"> newKryo { #newkryo }

```scala
newKryo(): Kryo
```

`newKryo`……FIXME

以下情况会使用 `newKryo`：

* 从 `KryoSerializer` 获取 [KryoFactory](#factory) 时
* 调用 `KryoSerializerInstance` 的 [borrowKryo](KryoSerializerInstance.md#borrowKryo) 时

## <span id="factory"> KryoFactory { #kryofactory }

```scala
factory: KryoFactory
```

`KryoSerializer` 为 [internalPool](#internalPool) 惰性地（按需且只一次）创建一个 `KryoFactory`。

## <span id="internalPool"> KryoPool { #kryopool }

`KryoSerializer` 惰性地（按需且只一次）创建一个自定义的 `KryoPool`。

以下情况会使用 `KryoPool`：

* [pool](#pool)
* [setDefaultClassLoader](#setDefaultClassLoader)

## <span id="supportsRelocationOfSerializedObjects"> supportsRelocationOfSerializedObjects { #supportsrelocationofserializedobjects }

```scala
supportsRelocationOfSerializedObjects: Boolean
```

`supportsRelocationOfSerializedObjects` 是 [Serializer](Serializer.md#supportsRelocationOfSerializedObjects) 抽象的一部分。

`supportsRelocationOfSerializedObjects` [创建一个新的 SerializerInstance](#newInstance)（假定它是 [KryoSerializerInstance](KryoSerializerInstance.md)），并请求它[获取 autoReset 字段的值](KryoSerializerInstance.md#getAutoReset)。
