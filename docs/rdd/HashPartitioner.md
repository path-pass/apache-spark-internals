# HashPartitioner { #hashpartitioner }

`HashPartitioner` 是一种 **按哈希值分区** 的 [Partitioner](Partitioner.md)。

!!! important
    `HashPartitioner` [把 null 键放在第 0 个分区](#getPartition)。

`HashPartitioner` 用作[默认 Partitioner](Partitioner.md#defaultPartitioner)。

## 创建实例 { #creating-instance }

创建 `HashPartitioner` 需要以下参数：

* <span id="partitions"> 分区数

## <span id="numPartitions"> 分区数 { #number-of-partitions }

```scala
numPartitions: Int
```

`numPartitions` 返回给定的[分区数](#partitions)。

`numPartitions` 是 [Partitioner](Partitioner.md#numPartitions) 抽象的一部分。

## <span id="getPartition"> 键对应的分区 { #partition-for-key }

```scala
getPartition(
  key: Any): Int
```

对于 `null` 键，`getPartition` 直接返回 `0`。

对于非 `null` 键，`getPartition` 用键的 [Object.hashCode]({{ java.api }}/java/lang/Object.html#hashCode()) 对[分区数](#numPartitions)取模。如果结果为负，`getPartition` 会加上分区数使其变为非负。

`getPartition` 是 [Partitioner](Partitioner.md#getPartition) 抽象的一部分。
