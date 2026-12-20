# 练习：通过行动操作 take 了解作业与分区

本练习旨在介绍行动操作 `take`，以及 `spark-shell` 和 Web UI 的使用，带你了解分区和作业的概念。

下面的代码片段创建一个包含 16 个元素、16 个分区的 RDD。

```
scala> val r1 = sc.parallelize(0 to 15, 16)
r1: org.apache.spark.rdd.RDD[Int] = ParallelCollectionRDD[26] at parallelize at <console>:18

scala> r1.partitions.size
res63: Int = 16

scala> r1.foreachPartition(it => println(">>> partition size: " + it.size))
...
>>> partition size: 1
>>> partition size: 1
>>> partition size: 1
>>> partition size: 1
>>> partition size: 1
>>> partition size: 1
>>> partition size: 1
>>> partition size: 1
... // the machine has 8 cores
... // so first 8 tasks get executed immediately
... // with the others after a core is free to take on new tasks.
>>> partition size: 1
...
>>> partition size: 1
...
>>> partition size: 1
...
>>> partition size: 1
>>> partition size: 1
...
>>> partition size: 1
>>> partition size: 1
>>> partition size: 1
```

16 个分区各有一个元素。

执行 `r1.take(1)` 时只会运行一个作业，因为只需在一个分区上执行一个任务。

!!! caution

    FIXME Web UI 截图：注意任务数

然而，执行 `r1.take(2)` 时会运行两个作业，因为 `take` 的实现假定第一个作业只需处理一个分区；如果得到的元素总数没有达到 `take` 请求的元素数，后续作业要处理的分区数就变为原来的 4 倍。

!!! caution

    FIXME Web UI 截图：注意任务数

你能猜出 `r1.take(15)` 会运行多少个作业吗？每个作业有多少个任务？

!!! caution

    FIXME Web UI 截图：注意任务数

答案：3。
