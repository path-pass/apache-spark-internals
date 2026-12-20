# RangePartitioner { #rangepartitioner }

`RangePartitioner` 是一种 [Partitioner](Partitioner.md)，它将可排序的记录划分到若干大致相等的区间中（可用于 **分桶分区**）。

`RangePartitioner`（*主要*）用于算子 [sortByKey](OrderedRDDFunctions.md#sortByKey)。

## 创建实例 { #creating-instance }

创建 `RangePartitioner` 需要以下参数：

* <span id="partitions"> 分区数提示
* <span id="rdd"> 键值对 [RDD](RDD.md)（`RDD[_ <: Product2[K, V]]`）
* <span id="ascending"> 标志 `ascending`（默认值：`true`）
* <span id="samplePointsPerPartitionHint"> samplePointsPerPartitionHint（默认值：`20`）

## <span id="numPartitions"> 分区数 { #number-of-partitions }

```scala
numPartitions: Int
```

`numPartitions` 是 [Partitioner](Partitioner.md#numPartitions) 抽象的一部分。

---

`numPartitions` 比[范围边界](#rangeBounds)数组的长度多 1（因为分区数为 0 或 1 时，[范围边界](#rangeBounds)的数量为 0）。

## <span id="getPartition"> 键对应的分区 { #partition-for-key }

```scala
getPartition(
  key: Any): Int
```

`getPartition` 是 [Partitioner](Partitioner.md#getPartition) 抽象的一部分。

---

`getPartition` 根据[范围边界](#rangeBounds)数组的长度走不同分支。

范围边界不超过 128 个时，`getPartition` 的结果要么是（[rangeBounds](#rangeBounds) 中）第一个小于 `key` 值的范围边界，要么是 128（如果在 [rangeBounds](#rangeBounds) 中没有找到这样的值）。`getPartition` 从 `0` 开始查找候选分区号，并遍历 [rangeBounds](#rangeBounds)，直到找到一个小于给定 `key` 值的范围边界，或者 [rangeBounds](#rangeBounds) 已遍历完。每次迭代，`getPartition` 都会把候选分区号加一。

[rangeBounds](#rangeBounds) 中的边界数超过 128 时，`getPartition`……FIXME

最后，如果打开了 [ascending](#ascending)，`getPartition` 返回候选分区号，否则将其翻转（即 [rangeBounds](#rangeBounds) 中的边界数减去候选分区号）。

## <span id="rangeBounds"> 范围边界 { #range-bounds }

```scala
rangeBounds: Array[K]
```

`rangeBounds` 是一个上界数组。

[分区数](#partitions)小于等于 1 时，`rangeBounds` 是空数组。

[分区](#partitions)多于 1 个时，`rangeBounds` 会确定每个分区的样本量。总样本量是 [samplePointsPerPartitionHint](#samplePointsPerPartitionHint) 乘以[分区数](#partitions)，上限为 `1e6`。`rangeBounds` 允许每个分区 3 倍过采样。

`rangeBounds`（按 `sampleSizePerPartition`）对[输入 RDD](#rdd) 的键进行[采样，生成摘要](#sketch)。

!!! note
    `rangeBounds` 中还有更多细节。

最后，`rangeBounds` [确定边界](#determineBounds)。

### <span id="determineBounds"> determineBounds { #determinebounds }

```scala
determineBounds[K: Ordering](
  candidates: ArrayBuffer[(K, Float)],
  partitions: Int): Array[K]
```

`determineBounds`……FIXME
