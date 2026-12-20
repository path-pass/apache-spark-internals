# MapPartitionsWithEvaluatorRDD { #mappartitionswithevaluatorrdd }

`MapPartitionsWithEvaluatorRDD` 是一种 [RDD](RDD.md)。

## 创建实例 { #creating-instance }

创建 `MapPartitionsWithEvaluatorRDD` 需要以下参数：

* <span id="prev"> 前一个 [RDD](RDD.md)
* <span id="evaluatorFactory"> [PartitionEvaluatorFactory](../PartitionEvaluatorFactory.md)

以下情况会创建 `MapPartitionsWithEvaluatorRDD`：

* 使用算子 [RDD.mapPartitionsWithEvaluator](RDD.md#mapPartitionsWithEvaluator) 时
* 使用算子 [RDDBarrier.mapPartitionsWithEvaluator](../barrier-execution-mode/RDDBarrier.md#mapPartitionsWithEvaluator) 时

## 计算分区 { #compute }

??? note "RDD"

    ```scala
    compute(
      split: Partition,
      context: TaskContext): Iterator[U]
    ```

    `compute` 是 [RDD](RDD.md#compute) 抽象的一部分。

`compute` 请求 [PartitionEvaluatorFactory](#evaluatorFactory) [创建一个 PartitionEvaluator](../PartitionEvaluatorFactory.md#createEvaluator)。

`compute` 调用[第一个父 RDD](RDD.md#firstParent) 的 [iterator](RDD.md#iterator)。

最后，`compute` 请求 [PartitionEvaluator](../PartitionEvaluator.md) [对该分区求值](../PartitionEvaluator.md#eval)。
