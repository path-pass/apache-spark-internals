== 分区与分区方式

=== 简介

从不同角色（程序员、运维人员、管理员）的角度看，关注 RDD 的重点也不同。开发者和数据科学家关注 RDD 的内容，而从性能角度看，关注的是 RDD 如何分布在集群中，即一个 RDD 包含多少个分区。

*分区*（又称 *split*）是大型分布式数据集的一个逻辑块。

[CAUTION]
====
FIXME

1. 分区数如何对应到任务数？如何验证？
2. 分区与任务之间的映射与数据本地性（如果有）有什么关系？ { #how-does-the-mapping-between-partitions-and-tasks-correspond-to-data-locality-if-any }
====

Spark 用分区管理数据，这有助于并行化分布式数据处理，同时把在 executor 之间发送数据产生的网络流量降到最低。

默认情况下，Spark 会尝试从就近的节点读取数据并载入 RDD。由于 Spark 通常访问分布式的分区数据，为了优化转换操作，它会创建分区来存放数据块。

这与数据在 HDFS 或 Cassandra 等数据存储中的布局方式一一对应（这些存储出于同样的原因对数据分区）。

特性：

* 大小
* 数量
* 分区方案
* 节点分布
* 重新分区

[TIP]
====
阅读以下文档，了解专家对这一主题的看法：

* [How Many Partitions Does An RDD Have?](https://databricks.gitbooks.io/databricks-spark-knowledge-base/content/performance_optimization/how_many_partitions_does_an_rdd_have.html)
* [Tuning Spark](https://spark.apache.org/docs/latest/tuning.html)（Spark 官方文档） { #httpssparkapacheorgdocslatesttuninghtmltuning-spark-the-official-documentation-of-spark }
====

默认情况下，Spark 会为每个 HDFS 分区创建一个 RDD 分区，HDFS 分区默认大小为 64MB（摘自 [Spark 编程指南](http://spark.apache.org/docs/latest/programming-guide.html#external-datasets)）。

RDD 会自动分区，无需程序员干预。不过，有时你会希望根据应用程序的需要调整分区的大小和数量，或者调整分区方案。

在 RDD 上使用方法 `def getPartitions: Array[Partition]`，可以得知该 RDD 的分区集合。

如 [View Task Execution Against Partitions Using the UI](https://github.com/databricks/spark-knowledgebase/blob/master/performance_optimization/how_many_partitions_does_an_rdd_have.md#view-task-execution-against-partitions-using-the-ui) 中所述：

> When a stage executes, you can see the number of partitions for a given stage in the Spark UI.

（阶段执行时，可以在 Spark UI 中看到该阶段的分区数。）

启动 `spark-shell` 亲自看看！

```
scala> sc.parallelize(1 to 100).count
res0: Long = 100
```

执行 Spark 作业（即 `sc.parallelize(1 to 100).count`）时，会在 [Spark shell 应用程序 UI](http://localhost:4040/jobs) 中看到以下内容。

.UI 中以 Total tasks 显示的分区数
image::spark-partitions-ui-stages.png[align="center"]

Total 中显示 `8` 个任务，是因为我用的是一台 8 核笔记本电脑，而默认情况下分区数等于 *所有* 可用核数。

```
$ sysctl -n hw.ncpu
8
```

许多转换操作的第二个输入参数可以用来请求最小分区数。

```
scala> sc.parallelize(1 to 100, 2).count
res1: Long = 100
```

.UI 中的 Total tasks 显示 2 个分区
image::spark-partitions-ui-stages-2-partitions.png[align="center"]

随时可以用 RDD 的方法 `partitions` 查询分区数：

```
scala> val ints = sc.parallelize(1 to 100, 4)
ints: org.apache.spark.rdd.RDD[Int] = ParallelCollectionRDD[1] at parallelize at <console>:24

scala> ints.partitions.size
res2: Int = 4
```

一般来说，分区越小、数量越多，就越容易把工作分配给更多的 worker；分区越大、数量越少，每次就能处理更多的数据；只要所有 worker 都保持忙碌，由于开销减少，工作可能完成得更快。

增加分区数会让每个分区的数据变少（甚至完全没有数据！）

对于 RDD 的每个分区，Spark 只能运行 1 个并发任务，并发任务数最多等于集群的核数。所以如果集群有 50 个核，RDD 至少应有 50 个分区（分区数可能还应达到核数的 [2 到 3 倍](http://spark.apache.org/docs/latest/tuning.html#level-of-parallelism)）。

至于如何选择“合适”的分区数，为了并行，分区数一般至少应与 executor 数量相同。调用 `sc.defaultParallelism` 可以得到这个计算值。

此外，分区数决定了把 RDD 保存到文件的行动操作会生成多少个文件。

分区大小的上限最终取决于 executor 的可用内存。

在第一个 RDD 转换操作中（例如用 `sc.textFile(path, partition)` 读取文件），参数 `partition` 会应用到该 RDD 后续的所有转换操作和行动操作。

每当发生 `shuffle` 时，分区都会在节点之间重新分布。重新分区在某些情况下可能引发 `shuffle`，但并不保证在所有情况下都会发生，而且它通常发生在行动操作阶段。

用 `rdd = SparkContext().textFile("hdfs://.../file.txt")` 读取文件创建 RDD 时，分区数可能会更少。理想情况下，得到的数据块数量与在 HDFS 中看到的相同，但如果文件中的行太长（超过数据块大小），分区就会更少。

为 RDD 设置分区数的首选方式，是在调用中直接把它作为第二个输入参数传入，例如 `rdd = sc.textFile("hdfs://.../file.txt", 400)`，其中 `400` 是分区数。这种情况下，Hadoop 的 `TextInputFormat` 会将数据切分成 400 个输入分片，这项工作由 Hadoop 而非 Spark 完成，速度会快得多。同时，代码会派生 400 个并发任务，尝试把 `file.txt` 直接加载到 400 个分区中。

只有未压缩的文件才能按上述方式处理。

对压缩文件（`file.txt.gz` 而不是 `file.txt` 之类）使用 `textFile` 时，Spark 会禁用切分，从而得到只有 1 个分区的 RDD（因为对 gzip 文件的读取无法并行）。这种情况下，要修改分区数，应当进行<<repartitioning, 重新分区>>。

有些操作（例如 `map`、`flatMap`、`filter`）不保留分区方式。

操作 `map`、`flatMap`、`filter` 会对每个分区应用一个函数。

=== [[repartitioning]][[repartition]] 重新分区 RDD：转换操作 `repartition`

[source, scala]
----
repartition(numPartitions: Int)(implicit ord: Ordering[T] = null): RDD[T]
----

`repartition` 就是传入 `numPartitions` 并打开 `shuffle` 的 <<coalesce, coalesce>>。

从下面的计算可以看出，`repartition(5)` 会以数据本地性 `NODE_LOCAL` 启动 5 个任务。

```
scala> lines.repartition(5).count
...
15/10/07 08:10:00 INFO DAGScheduler: Submitting 5 missing tasks from ResultStage 7 (MapPartitionsRDD[19] at repartition at <console>:27)
15/10/07 08:10:00 INFO TaskSchedulerImpl: Adding task set 7.0 with 5 tasks
15/10/07 08:10:00 INFO TaskSetManager: Starting task 0.0 in stage 7.0 (TID 17, localhost, partition 0,NODE_LOCAL, 2089 bytes)
15/10/07 08:10:00 INFO TaskSetManager: Starting task 1.0 in stage 7.0 (TID 18, localhost, partition 1,NODE_LOCAL, 2089 bytes)
15/10/07 08:10:00 INFO TaskSetManager: Starting task 2.0 in stage 7.0 (TID 19, localhost, partition 2,NODE_LOCAL, 2089 bytes)
15/10/07 08:10:00 INFO TaskSetManager: Starting task 3.0 in stage 7.0 (TID 20, localhost, partition 3,NODE_LOCAL, 2089 bytes)
15/10/07 08:10:00 INFO TaskSetManager: Starting task 4.0 in stage 7.0 (TID 21, localhost, partition 4,NODE_LOCAL, 2089 bytes)
...
```

执行 `repartition(1)` 后可以看到变化：它以数据本地性 `PROCESS_LOCAL` 启动 2 个任务。

```
scala> lines.repartition(1).count
...
15/10/07 08:14:09 INFO DAGScheduler: Submitting 2 missing tasks from ShuffleMapStage 8 (MapPartitionsRDD[20] at repartition at <console>:27)
15/10/07 08:14:09 INFO TaskSchedulerImpl: Adding task set 8.0 with 2 tasks
15/10/07 08:14:09 INFO TaskSetManager: Starting task 0.0 in stage 8.0 (TID 22, localhost, partition 0,PROCESS_LOCAL, 2058 bytes)
15/10/07 08:14:09 INFO TaskSetManager: Starting task 1.0 in stage 8.0 (TID 23, localhost, partition 1,PROCESS_LOCAL, 2058 bytes)
...
```

请注意，Spark 会对压缩文件禁用切分，并创建只有 1 个分区的 RDD。这种情况下，可以像下面这样先用 `sc.textFile('demo.gz')`，再用 `rdd.repartition(100)` 重新分区：

```
rdd = sc.textFile('demo.gz')
rdd = rdd.repartition(100)
```

执行这两行后，`rdd` 最终恰好有 100 个大小大致相等的分区。

* `rdd.repartition(N)` 执行一次 `shuffle`，把数据切分成 `N` 份
** 分区以轮询方式进行

TIP: 如果现有分区方案不适用，可以编写自己的自定义分区器。

TIP: 熟悉一下 [Hadoop 的 TextInputFormat](https://hadoop.apache.org/docs/current/api/org/apache/hadoop/mapred/TextInputFormat.html) 会很有帮助。

=== [[coalesce]] 转换操作 `coalesce`

[source, scala]
----
coalesce(numPartitions: Int, shuffle: Boolean = false)(implicit ord: Ordering[T] = null): RDD[T]
----

转换操作 `coalesce` 用于修改分区数。根据标志 `shuffle`（默认关闭，即 `false`），它可能触发 shuffle。

在下面的示例中，先用 `parallelize` 将一个包含 10 个数字的本地序列转换为 RDD，然后对该 RDD 执行 `coalesce`，第一次不 shuffle，第二次 shuffle（注意参数 `shuffle` 分别为 `false` 和 `true`）。

!!! tip
    用 [toDebugString](lineage.md#toDebugString) 查看 [RDD 血缘图](lineage.md)。

```
scala> val rdd = sc.parallelize(0 to 10, 8)
rdd: org.apache.spark.rdd.RDD[Int] = ParallelCollectionRDD[0] at parallelize at <console>:24

scala> rdd.partitions.size
res0: Int = 8

scala> rdd.coalesce(numPartitions=8, shuffle=false)   // <1>
res1: org.apache.spark.rdd.RDD[Int] = CoalescedRDD[1] at coalesce at <console>:27

scala> res1.toDebugString
res2: String =
(8) CoalescedRDD[1] at coalesce at <console>:27 []
 |  ParallelCollectionRDD[0] at parallelize at <console>:24 []

scala> rdd.coalesce(numPartitions=8, shuffle=true)
res3: org.apache.spark.rdd.RDD[Int] = MapPartitionsRDD[5] at coalesce at <console>:27

scala> res3.toDebugString
res4: String =
(8) MapPartitionsRDD[5] at coalesce at <console>:27 []
 |  CoalescedRDD[4] at coalesce at <console>:27 []
 |  ShuffledRDD[3] at coalesce at <console>:27 []
 +-(8) MapPartitionsRDD[2] at coalesce at <console>:27 []
    |  ParallelCollectionRDD[0] at parallelize at <console>:24 []
```
<1> `shuffle` 默认为 `false`，这里为了演示而显式写出。注意分区数与源 RDD `rdd` 的分区数保持相同。
