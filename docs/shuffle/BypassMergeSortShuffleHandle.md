# BypassMergeSortShuffleHandle { #bypassmergesortshufflehandle }

`BypassMergeSortShuffleHandle` 是一种 [BaseShuffleHandle](BaseShuffleHandle.md)，`SortShuffleManager` 在[注册 shuffle](SortShuffleManager.md#registerShuffle) 时，如果[可以跳过数据的归并排序](SortShuffleWriter.md#shouldBypassMergeSort)，就会使用它。

`SerializedShuffleHandle` 指示 `SortShuffleManager` 在收到获取 [ShuffleWriter](SortShuffleManager.md#getWriter) 的请求时使用 [BypassMergeSortShuffleWriter](BypassMergeSortShuffleWriter.md)。

## 创建实例 { #creating-instance }

创建 `BypassMergeSortShuffleHandle` 需要以下参数：

* <span id="shuffleId"> Shuffle ID
* <span id="dependency"> [ShuffleDependency](../rdd/ShuffleDependency.md)

以下情况会创建 `BypassMergeSortShuffleHandle`：

* 从 `SortShuffleManager` 获取与该 [ShuffleDependency](#dependency) 对应的 [ShuffleHandle](SortShuffleManager.md#registerShuffle) 时

## 演示 { #demo }

```scala
val rdd = sc.parallelize(0 to 8).groupBy(_ % 3)

assert(rdd.dependencies.length == 1)

import org.apache.spark.ShuffleDependency
val shuffleDep = rdd.dependencies.head.asInstanceOf[ShuffleDependency[Int, Int, Int]]

assert(shuffleDep.mapSideCombine == false, "mapSideCombine should be disabled")
assert(shuffleDep.aggregator.isDefined)
```

```scala
// Use ':paste -raw' mode to paste the code
package org.apache.spark
object open {
  import org.apache.spark.SparkContext
  def bypassMergeThreshold(sc: SparkContext) = {
    import org.apache.spark.internal.config.SHUFFLE_SORT_BYPASS_MERGE_THRESHOLD
    sc.getConf.get(SHUFFLE_SORT_BYPASS_MERGE_THRESHOLD)
  }
}
```

```scala
import org.apache.spark.open
val bypassMergeThreshold = open.bypassMergeThreshold(sc)

assert(shuffleDep.partitioner.numPartitions < bypassMergeThreshold)
```

```scala
import org.apache.spark.shuffle.sort.BypassMergeSortShuffleHandle
// BypassMergeSortShuffleHandle is private[spark]
// so the following won't work :(
// assert(shuffleDep.shuffleHandle.isInstanceOf[BypassMergeSortShuffleHandle[Int, Int]])
assert(shuffleDep.shuffleHandle.toString.contains("BypassMergeSortShuffleHandle"))
```
