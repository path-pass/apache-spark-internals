# BaseShuffleHandle { #baseshufflehandle }

`BaseShuffleHandle` 是一种 [ShuffleHandle](ShuffleHandle.md)，从 `SortShuffleManager` 获取 [ShuffleHandle](SortShuffleManager.md#registerShuffle) 时，如果无法选用其他专用的 [ShuffleHandle](#extensions)，就使用 `BaseShuffleHandle` 记录以下参数：

* <span id="shuffleId"> Shuffle ID
* <span id="dependency"> [ShuffleDependency](../rdd/ShuffleDependency.md)

## 扩展 { #extensions }

* [BypassMergeSortShuffleHandle](BypassMergeSortShuffleHandle.md)
* [SerializedShuffleHandle](SerializedShuffleHandle.md)

## 演示 { #demo }

用以下 Spark 属性启动一个 Spark 应用程序（例如 spark-shell），使 Spark 选用 `BaseShuffleHandle`：

* `spark.shuffle.spill.numElementsForceSpillThreshold=1`
* `spark.shuffle.sort.bypassMergeThreshold=1`

```bash
./bin/spark-shell \
    --conf spark.shuffle.spill.numElementsForceSpillThreshold=1 \
    --conf spark.shuffle.sort.bypassMergeThreshold=1
```

创建一个 RDD，使其分区数（`numSlices`）大于配置属性 [spark.shuffle.sort.bypassMergeThreshold](../configuration-properties.md#spark.shuffle.sort.bypassMergeThreshold) 的值。

```scala
val rdd = sc.parallelize(0 to 4, numSlices = 2).groupBy(_ % 2)
```

```scala
assert(rdd.getNumPartitions == 2)
```

```text
scala> rdd.dependencies
DEBUG SortShuffleManager: Can't use serialized shuffle for shuffle 0 because an aggregator is defined
res0: Seq[org.apache.spark.Dependency[_]] = List(org.apache.spark.ShuffleDependency@1160c54b)
```

```scala
import org.apache.spark.ShuffleDependency
val shuffleDep = rdd.dependencies(0).asInstanceOf[ShuffleDependency[Int, Int, Int]]
```

```scala
// mapSideCombine is disabled
assert(shuffleDep.mapSideCombine == false)
```

```scala
// aggregator defined
assert(shuffleDep.aggregator.isDefined)
```

```text
scala> shuffleDep.aggregator.get.getClass
val res11: Class[_ <: org.apache.spark.Aggregator[Int,Int,Int]] = class org.apache.spark.Aggregator
```

注意 reduce 分区数小于配置属性 [spark.shuffle.sort.bypassMergeThreshold](../configuration-properties.md#spark.shuffle.sort.bypassMergeThreshold)。

```scala
assert(shuffleDep.partitioner.numPartitions == 2)
```

```text
scala> print(shuffleDep.shuffleHandle)
org.apache.spark.shuffle.sort.SerializedShuffleHandle@2b648069
```
