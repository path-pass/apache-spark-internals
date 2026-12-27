# CoalescedRDD { #coalescedrdd }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`CoalescedRDD` 是一种 [RDD](RDD.md)，它按照 [PartitionCoalescer](#partitionCoalescer) 给出的分组组织父 RDD 的分区，每组对应一个分区。通常用于把父 RDD 的分区合并为较少的分区。

## 创建实例 { #creating-instance }

创建 `CoalescedRDD` 需要以下参数：

* <span id="prev"> 父 [RDD](RDD.md)
* <span id="maxPartitions"> 期望的分区数（必须为正数，除非与父 RDD 的分区数相等）
* <span id="partitionCoalescer"> `PartitionCoalescer`（可选，必须可序列化）

以下情况会创建 `CoalescedRDD`：

* 使用 [RDD.coalesce](RDD.md#coalesce) 算子时。如果启用了 `shuffle` 标志，父 RDD 是一个 [ShuffledRDD](ShuffledRDD.md)
* 执行 Spark SQL 的物理算子 `GroupPartitionsExec` 时

## 分区 { #getPartitions }

```scala
getPartitions: Array[Partition]
```

`getPartitions` 是 [RDD](RDD.md#getPartitions) 抽象的一部分。

`getPartitions` 使用给定的 [PartitionCoalescer](#partitionCoalescer) 对父 RDD 的分区分组，并为每一组创建一个 `CoalescedRDDPartition`。

如果没有指定，则使用 `DefaultPartitionCoalescer`：

* 父 RDD 没有首选位置时，直接把相邻的分区分为一组
* 父 RDD 有首选位置时，在各组分区数均衡与数据本地性之间折中

使用 `DefaultPartitionCoalescer` 时，如果父 RDD 的分区数少于 [maxPartitions](#maxPartitions)，结果的分区数也会较少。

## 依赖 { #getDependencies }

```scala
getDependencies: Seq[Dependency[_]]
```

`getDependencies` 是 [RDD](RDD.md#dependencies) 抽象的一部分。

`getDependencies` 返回对父 RDD 的 [NarrowDependency](NarrowDependency.md)。因此，合并分区本身不需要 shuffle。

## 计算分区 { #compute }

```scala
compute(
  partition: Partition,
  context: TaskContext): Iterator[T]
```

`compute` 是 [RDD](RDD.md#compute) 抽象的一部分。

`compute` 依次计算给定分区对应的各个父分区，并把结果连接成一个迭代器。

## 首选位置 { #getPreferredLocations }

```scala
getPreferredLocations(
  partition: Partition): Seq[String]
```

`getPreferredLocations` 是 [RDD](RDD.md#preferredLocations) 抽象的一部分。

`getPreferredLocations` 返回分组时为该分区选定的首选主机（如果有）。
