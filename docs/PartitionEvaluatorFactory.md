---
tags:
  - DeveloperApi
---

# PartitionEvaluatorFactory { #partitionevaluatorfactory }

`PartitionEvaluatorFactory[T, U]` 是 [PartitionEvaluator 工厂](#implementations)的[抽象](#contract)。

`PartitionEvaluatorFactory` 是 `Serializable`（[Java]({{ java.api }}/java/io/Serializable.html)）。

## 契约 { #contract }

### 创建 PartitionEvaluator { #createEvaluator }

```scala
createEvaluator(): PartitionEvaluator[T, U]
```

创建 [PartitionEvaluator](PartitionEvaluator.md)

以下情况会使用：

* 请求 `MapPartitionsWithEvaluatorRDD` [计算分区](rdd/MapPartitionsWithEvaluatorRDD.md#compute)时
* 请求 `ZippedPartitionsWithEvaluatorRDD` [计算分区](rdd/ZippedPartitionsWithEvaluatorRDD.md#compute)时

## 实现 { #implementations }

!!! note
    Spark Core 中没有内置实现，但 [Spark SQL]({{ book.spark_sql }}) 中有。
