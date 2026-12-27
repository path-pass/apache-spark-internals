# ZippedPartitionsWithEvaluatorRDD { #zippedpartitionswithevaluatorrdd }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ZippedPartitionsWithEvaluatorRDD` 是一种 [RDD](RDD.md)，它把两个 RDD 中编号相同的分区配对，并用 `PartitionEvaluator` 计算每一对分区。

`ZippedPartitionsWithEvaluatorRDD` 扩展 `ZippedPartitionsBaseRDD`，两个 RDD 的分区数必须相同，但每个分区中的元素个数可以不同。

## 创建实例 { #creating-instance }

创建 `ZippedPartitionsWithEvaluatorRDD` 需要以下参数：

* <span id="rdd1"> 第一个 [RDD](RDD.md)
* <span id="rdd2"> 第二个 [RDD](RDD.md)
* <span id="evaluatorFactory"> `PartitionEvaluatorFactory`

使用 `RDD.zipPartitionsWithEvaluator` 算子时，会创建 `ZippedPartitionsWithEvaluatorRDD`。

## 计算分区 { #compute }

```scala
compute(
  split: Partition,
  context: TaskContext): Iterator[U]
```

`compute` 是 [RDD](RDD.md#compute) 抽象的一部分。

`compute` 先用 [PartitionEvaluatorFactory](#evaluatorFactory) 创建一个 `PartitionEvaluator`，再用它处理分区编号，以及两个 RDD 对应分区的迭代器。

!!! note

    只有一个输入 RDD 时，对应的是 [MapPartitionsWithEvaluatorRDD](MapPartitionsWithEvaluatorRDD.md)。
