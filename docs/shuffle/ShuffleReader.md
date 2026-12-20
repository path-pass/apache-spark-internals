# ShuffleReader { #shufflereader }

`ShuffleReader` 是对 [shuffle 数据块读取器](#implementations)的[抽象](#contract)，这些读取器可以[为 reduce 任务读取合并后的键值记录](#read)。

## 契约 { #contract }

### <span id="read"> 为 reduce 任务读取合并后的记录 { #reading-combined-records-for-reduce-task }

```scala
read(): Iterator[Product2[K, C]]
```

以下情况会使用：

* 请求 [CoGroupedRDD](../rdd/CoGroupedRDD.md#compute) 或 [ShuffledRDD](../rdd/ShuffledRDD.md#compute) 计算与 `ShuffleDependency` 依赖对应的分区时
* 调用 `ShuffledRowRDD`（[Spark SQL]({{ book.spark_sql }}/ShuffledRowRDD)）的 `compute` 计算分区时

## 实现 { #implementations }

* [BlockStoreShuffleReader](BlockStoreShuffleReader.md)
