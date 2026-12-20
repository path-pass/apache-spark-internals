# Partitioner { #partitioner }

`Partitioner` 是[分区器](#implementations)的[抽象](#contract)，分区器定义键值对 RDD 中的元素如何按键分区。

`Partitioner` [把键映射到分区 ID](#getPartition)（从 0 到 [numPartitions](#numPartitions)，不含后者）。

`Partitioner` 确保键相同的记录位于同一个分区。

`Partitioner` 实现了 Java 的 `Serializable` 接口。

## 契约 { #contract }

### <span id="getPartition"> 键对应的分区 { #partition-for-key }

```scala
getPartition(
  key: Any): Int
```

给定键对应的分区 ID

### <span id="numPartitions"> 分区数 { #number-of-partitions }

```scala
numPartitions: Int
```

## 实现 { #implementations }

* [HashPartitioner](HashPartitioner.md)
* [RangePartitioner](RangePartitioner.md)
