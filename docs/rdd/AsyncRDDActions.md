# AsyncRDDActions { #asyncrddactions }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`AsyncRDDActions` 是 [RDD](RDD.md) 的一组异步[行动](#actions)。它们提交作业后立即返回 `FutureAction`，不等待作业完成。

[RDD](RDD.md) 的伴生对象提供了隐式转换 `rddToAsyncRDDActions`，因此可以直接在 RDD 上使用这些行动（需要元素类型的隐式 `ClassTag`）。

## 创建实例 { #creating-instance }

创建 `AsyncRDDActions` 需要以下参数：

* <span id="self"> [RDD](RDD.md)

## 异步行动 { #actions }

行动 | 返回类型 | 说明
-----|----------|-----
<span id="countAsync"> `countAsync` | `FutureAction[Long]` | 统计元素个数
<span id="collectAsync"> `collectAsync` | `FutureAction[Seq[T]]` | 获取所有元素
<span id="takeAsync"> `takeAsync` | `FutureAction[Seq[T]]` | 获取前 `num` 个元素
<span id="foreachAsync"> `foreachAsync` | `FutureAction[Unit]` | 对每个元素执行函数
<span id="foreachPartitionAsync"> `foreachPartitionAsync` | `FutureAction[Unit]` | 对每个分区执行函数

除 `takeAsync` 外，其他行动都使用 [SparkContext](../SparkContext.md) 的 `submitJob`，只提交一个作业。

### takeAsync { #takeAsync-details }

`takeAsync` 可能依次提交多个作业（`ComplexFutureAction`），直到取得足够的元素，或扫描完所有分区：

1. 第一个作业最多扫描的分区数由配置属性 `spark.rdd.limit.initialNumPartitions` 决定
2. 如果元素不够，再提交下一个作业，继续扫描剩余的分区。还没有取得任何元素时，扫描的分区数为已扫描分区数乘以 `spark.rdd.limit.scaleUpFactor`（至少为 `2`）；否则根据已取得的元素数估算，并多估 50%，但不超过前一种情况的分区数

## 演示 { #demo }

```scala
val rdd = sc.range(0, 100)

import scala.concurrent.Await
import scala.concurrent.duration._
val count = Await.result(rdd.countAsync(), 10.seconds)
```
