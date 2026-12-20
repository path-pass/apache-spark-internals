---
tags:
  - DeveloperApi
---

# PartitionEvaluator { #partitionevaluator }

`PartitionEvaluator[T, U]` 是[分区求值器](#implementations)的[抽象](#contract)，可以[计算（_求值_）一个或多个 RDD 分区](#eval)。

## 契约 { #contract }

### 计算分区 { #eval }

```scala
eval(
  partitionIndex: Int,
  inputs: Iterator[T]*): Iterator[U]
```

以下情况会使用：

* 请求 `MapPartitionsWithEvaluatorRDD` [计算分区](rdd/MapPartitionsWithEvaluatorRDD.md#compute)时
* 请求 `ZippedPartitionsWithEvaluatorRDD` [计算分区](rdd/ZippedPartitionsWithEvaluatorRDD.md#compute)时

## 实现 { #implementations }

!!! note
    Spark Core 中没有内置实现，但 [Spark SQL]({{ book.spark_sql }}) 中有。
