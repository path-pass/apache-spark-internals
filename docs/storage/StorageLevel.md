---
tags:
  - DeveloperApi
---

# StorageLevel { #storagelevel }

`StorageLevel` 是以下一组用于控制 [RDD](../rdd/RDD.md) 存储方式的标志。

标志 | 默认值
-----|--------------
 <span id="_useDisk"><span id="useDisk"> `useDisk` | `false`
 <span id="_useMemory"><span id="useMemory"> `useMemory` | `true`
 <span id="_useOffHeap"><span id="useOffHeap"> `useOffHeap` | `false`
 <span id="_deserialized"><span id="deserialized"> `deserialized` | `false`
 <span id="_replication"><span id="replication"> `replication` | 1

## 限制 { #restrictions }

1. 为了计算哈希码，[replication](#replication) 必须小于 `40`
1. [堆外存储级别](#useOffHeap)不支持以[反序列化](#deserialized)后的形式存储数据

## <span id="isValid"> 有效性校验 { #validation }

```scala
isValid: Boolean
```

以下条件全部成立时，`StorageLevel` 被视为 **有效**：

1. 使用[内存](#useMemory)或[磁盘](#useDisk)
1. [副本数](#replication)为正数，介于默认值 `1` 和 [40](#restrictions) 之间

## <span id="Externalizable"> Externalizable { #externalizable }

`DirectTaskResult` 实现了 `Externalizable`（[Java]({{ java.api }}/java/io/Externalizable.html)）接口。

### <span id="writeExternal"> writeExternal { #writeexternal }

```scala
writeExternal(
  out: ObjectOutput): Unit
```

`writeExternal` 是 `Externalizable`（[Java]({{ java.api }}/java/io/Externalizable.html#writeExternal(java.io.ObjectOutput))）抽象的一部分。

`writeExternal` 先写出该 `StorageLevel` 的[位表示](#toInt)，再写出其 [replication](#_replication)。

## <span id="toInt"> 整数的二进制表示 { #bitwise-integer-representation }

```scala
toInt: Int
```

`toInt` 将该 `StorageLevel` 转换为二进制数值。它按以下顺序检查各个标志，并将已启用标志对应的比特位置为 1：

1. [deserialized](#_deserialized)
1. [useOffHeap](#_useOffHeap)
1. [useMemory](#_useMemory)
1. [useDisk](#_useDisk)

换句话说，下面这个数的二进制表示说明该 `StorageLevel` 同时启用了 [deserialized](#_deserialized) 和 [useMemory](#_useMemory) 标志：

```scala
import org.apache.spark.storage.StorageLevel.MEMORY_ONLY
assert(MEMORY_ONLY.toInt == (0 | 1 | 4))

scala> println(MEMORY_ONLY.toInt.toBinaryString)
101
```

以下情况会使用 `toInt`：

* 调用 `StorageLevel` 的 [writeExternal](#writeExternal) 和 [hashCode](#hashCode) 时
