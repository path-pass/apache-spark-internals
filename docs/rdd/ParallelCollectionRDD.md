# ParallelCollectionRDD { #parallelcollectionrdd }

`ParallelCollectionRDD` 是由元素集合构成的 RDD，有 `numSlices` 个分区和可选的 `locationPrefs`。

`ParallelCollectionRDD` 是方法 `SparkContext.parallelize` 和 `SparkContext.makeRDD` 的结果。

数据集合被切分成 `numSlices` 片。

它使用 `ParallelCollectionPartition`。
