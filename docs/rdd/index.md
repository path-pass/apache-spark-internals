# 弹性分布式数据集（RDD） { #resilient-distributed-dataset-rdd }

**弹性分布式数据集（Resilient Distributed Dataset）**（简称 *RDD*）是 Apache Spark 中最主要的数据抽象，也是 Spark 的核心（我常把这部分称为 *Spark Core*）。

!!! note "RDD 的起源"
    提出 RDD 概念的原始论文是 Matei Zaharia 等人的 [Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing](https://cs.stanford.edu/~matei/papers/2012/nsdi_spark.pdf)。

    读这篇论文，跳过本页剩下的内容吧。这能为你节省大量宝贵的时间 😎

`RDD` 描述的是一个在分布式记录集合（分布在[一个或多个分区](RDD.md#getPartitions)上）之上进行的、容错且具备弹性的计算。

!!! note "RDD 与 Scala 集合"
    RDD 与 Scala 集合很像，区别只在于分布方式：RDD 在多个 JVM 上计算，而 Scala 集合只存在于单个 JVM 中。

借助 RDD，Spark 隐藏了数据的分区以及由此带来的分布细节，这使得开发者能够设计出一个并行计算框架，并为四种主流编程语言提供更高层的编程接口（API）。

RDD 的特性（拆解其名称）：

* **弹性（Resilient）**，即借助 [RDD 血缘图](lineage.md) 实现容错，因此能够重新计算因节点故障而丢失或损坏的分区。
* **分布式（Distributed）**，数据分布在 Spark 集群的多个节点上
* **数据集（Dataset）** 是[已分区数据](spark-rdd-partitions.md)的集合，其中可以是原始类型的值，也可以是由值组成的复合值，例如元组或其他对象（代表你所处理数据的记录）。

![不同类型的 RDD](../images/spark-rdds.png)

摘自 [org.apache.spark.rdd.RDD]({{ spark.api }}/org/apache/spark/rdd/RDD.html) 的 scaladoc：

> A Resilient Distributed Dataset (RDD), the basic abstraction in Spark.
> Represents an immutable, partitioned collection of elements that can be operated on in parallel.
>
> （弹性分布式数据集（RDD），Spark 中的基本抽象。表示一个不可变的、已分区的元素集合，可以对其进行并行操作。）

摘自关于 RDD 的原始论文 [Resilient Distributed Datasets: A Fault-Tolerant Abstraction for In-Memory Cluster Computing](https://cs.stanford.edu/~matei/papers/2012/nsdi_spark.pdf)：

> Resilient Distributed Datasets (RDDs) are a distributed memory abstraction that lets programmers perform in-memory computations on large clusters in a fault-tolerant manner.
>
> （弹性分布式数据集（RDD）是一种分布式内存抽象，让程序员能够以容错的方式在大型集群上执行内存计算。）

除了上述特性（直接体现在这一数据抽象的名称 RDD 中）之外，它还具有以下特性：

* **内存中（In-Memory）**，即 RDD 中的数据会尽可能多（大小）、尽可能久（时间）地存放在内存中。
* **不可变（Immutable）** 或 **只读（Read-Only）**，即创建后就不会改变，只能通过转换变成新的 RDD。
* **惰性求值（Lazy evaluated）**，即 RDD 中的数据在执行触发计算的行动之前，不会被生成或转换。
* **可缓存（Cacheable）**，即可以把所有数据保存在持久化“存储”中，如内存（默认且最推荐）或磁盘（因访问速度最不推荐）。
* **并行（Parallel）**，即并行处理数据。
* **有类型（Typed）**——RDD 的记录有类型，例如 `RDD[Long]` 中的 `Long`，或 `RDD[(Int, String)]` 中的 `(Int, String)`。
* **已分区（Partitioned）**——记录被分区（拆分为逻辑分区）并分布到集群中的各个节点上。
* **位置偏好（Location-Stickiness）**——`RDD` 可以为计算分区定义 <<preferredLocations, 放置偏好>>（尽可能靠近记录）。

!!! note
    **首选位置（Preferred location）**（又称 *本地性偏好*、*放置偏好* 或 *本地性信息*）是关于 RDD 记录所在位置的信息（Spark 的 [DAGScheduler](../scheduler/DAGScheduler.md#preferred-locations) 用它来决定在哪里计算分区，使任务尽可能靠近数据）。

RDD 中分区的计算在设计上就是一个分布式过程。为了实现均匀的 *数据分布*，并利用数据本地性（在 HDFS 或 Apache Kafka 这类默认就对数据分区的分布式系统中），RDD 被 *分区* 为固定数量的[分区](spark-rdd-partitions.md)——即数据的逻辑块（部分）。这种逻辑划分仅用于处理，内部并没有真正切分。每个分区由若干 *记录* 组成。

![RDD](../images/spark-rdd-partitioned-distributed.png)

[分区是并行的单位](spark-rdd-partitions.md)。可以使用 [RDD.repartition](spark-rdd-partitions.md#repartition) 或 [RDD.coalesce](spark-rdd-partitions.md#coalesce) 转换来控制 RDD 的分区数。Spark 会尽量靠近数据，避免把时间浪费在通过 RDD shuffle 跨网络传输数据上，并按照存储布局创建所需数量的分区，从而优化数据访问。这就在分布式数据存储（如 HDFS 或 Cassandra）中的（物理）数据与分区之间形成了一一对应。

RDD 支持两类操作：

* [转换操作（transformation）](#transformations)——返回另一个 RDD 的惰性操作。
* [行动操作（action）](#actions)——触发计算并返回值的操作。

创建 RDD 的动机（[据作者所说](https://www.cs.berkeley.edu/~matei/papers/2012/nsdi_spark.pdf)）来自现有计算框架处理效率低下的两类应用程序：

* 机器学习和图计算中的 **迭代算法**
* 在同一数据集上进行即席查询的 **交互式数据挖掘工具**

目标是在多个数据密集型工作负载之间复用内存中的中间结果，而无需跨网络复制大量数据。

从技术上讲，RDD 遵循由五个主要内在属性定义的[契约](RDD.md#contract)：

* **父 RDD**（又称 [RDD 依赖](RDD.md#dependencies)）
* 数据集被划分成的[分区](spark-rdd-partitions.md)数组
* 用于在分区上执行计算的 [compute](RDD.md#compute) 函数
* 可选的 [Partitioner](Partitioner.md)，定义键如何哈希以及键值对如何分区（针对键值型 RDD）
* 可选的[首选位置](RDD.md#preferredLocations)（又称 *本地性信息*），即分区记录所在或读取最近的主机

这种 RDD 抽象支持一组富有表现力的操作，而无需为每种操作修改调度器。

RDD 是 [SparkContext](../SparkContext.md)（可通过 `context` 属性获取）中一个有名称（`name`）且有唯一标识（`id`）的实体。

RDD 只存在于唯一的一个 [SparkContext](../SparkContext.md) 中，SparkContext 构成了一道逻辑边界。

!!! note
    RDD [不能在](../SparkContext.md#sparkcontext-and-rdd)多个 `SparkContexts` 之间共享。

RDD 可以有一个可选的友好名称，通过 `name` 访问，并可用 `=` 修改：

```text
scala> val ns = sc.parallelize(0 to 10)
ns: org.apache.spark.rdd.RDD[Int] = ParallelCollectionRDD[2] at parallelize at <console>:24

scala> ns.id
res0: Int = 2

scala> ns.name
res1: String = null

scala> ns.name = "Friendly name"
ns.name: String = Friendly name

scala> ns.name
res2: String = Friendly name

scala> ns.toDebugString
res3: String = (8) Friendly name ParallelCollectionRDD[2] at parallelize at <console>:24 []
```

RDD 是一个指令容器，描述了如何物化大规模（数组形式的）分布式数据，以及如何把数据切分成分区，以便 Spark（通过 [executor](../executor/Executor.md)）持有其中一部分。

一般来说，数据分布有助于并行处理，让一个任务处理一块最终可以放进内存的数据。

Spark 并行地执行作业，RDD 被切分成分区，以便并行处理和写出。在一个分区内部，数据是顺序处理的。

保存分区会生成多个 part 文件，而不是单个文件（除非只有一个分区）。

## 转换 { #transformations }

**转换（transformation）** 是 RDD 上返回另一个 RDD 的惰性操作（例如 `map`、`flatMap`、`filter`、`reduceByKey`、`join`、`cogroup` 等）。

详见 [转换](spark-rdd-transformations.md)。

## 行动 { #actions }

**行动（action）** 是触发 [RDD 转换](#transformations) 执行并返回一个值（给 Spark driver，即用户程序）的操作。

详见 [行动](spark-rdd-actions.md)。

## 创建 RDD { #creating-rdds }

### SparkContext.parallelize { #parallelize }

创建 RDD 的一种方式是使用 `SparkContext.parallelize` 方法。它接收一个元素集合，如下所示（`sc` 是一个 SparkContext 实例）：

```text
scala> val rdd = sc.parallelize(1 to 1000)
rdd: org.apache.spark.rdd.RDD[Int] = ParallelCollectionRDD[0] at parallelize at <console>:25
```

你也可以把样本数据随机化：

```text
scala> val data = Seq.fill(10)(util.Random.nextInt)
data: Seq[Int] = List(-964985204, 1662791, -1820544313, -383666422, -111039198, 310967683, 1114081267, 1244509086, 1797452433, 124035586)

scala> val rdd = sc.parallelize(data)
rdd: org.apache.spark.rdd.RDD[Int] = ParallelCollectionRDD[0] at parallelize at <console>:29
```

既然使用 Spark 是为了处理超出自己笔记本电脑处理能力的数据，`SparkContext.parallelize` 主要用于在 Spark shell 中学习 Spark。

`SparkContext.parallelize` 要求所有数据都存放在单台机器——Spark driver——上，最终会碰到你笔记本电脑的上限。

### SparkContext.makeRDD { #makeRDD }

```text
scala> sc.makeRDD(0 to 1000)
res0: org.apache.spark.rdd.RDD[Int] = ParallelCollectionRDD[1] at makeRDD at <console>:25
```

### SparkContext.textFile { #textFile }

创建 RDD 最简单的方式之一，是用 `SparkContext.textFile` 读取文件。

你可以使用本地的 `README.md` 文件（然后对其中的行做 `flatMap`，得到一个单词 RDD）：

```text
scala> val words = sc.textFile("README.md").flatMap(_.split("\\W+")).cache
words: org.apache.spark.rdd.RDD[String] = MapPartitionsRDD[27] at flatMap at <console>:24
```

!!! note
    这里对它做了[缓存](spark-rdd-caching.md)，这样每次使用 `words` 时就不必重新计算。

## Web UI 中的 RDD { #rdds-in-web-ui }

在 Web UI 中查看 RDD 很有启发性，对于 [Spark shell](../tools/spark-shell.md)，Web UI 位于 <http://localhost:4040>。

执行下面的 Spark 应用程序（在 `spark-shell` 中逐行输入）：

```scala
val ints = sc.parallelize(1 to 100) // (1)!
ints.setName("Hundred ints")        // (2)!
ints.cache                          // (3)!
ints.count                          // (4)!
```

1. 创建一个包含一百个数字的 RDD（分区数尽可能多）
2. 设置 RDD 的名称
3. 出于性能考虑缓存该 RDD，这也让它在 Web UI 的 Storage 标签页中可见
4. 执行行动（并物化该 RDD）

执行上述代码后，你应该能在 Web UI 中看到：

![带自定义名称的 RDD](../images/spark-ui-rdd-name.png)

点击 RDD 的名称（位于 *RDD Name* 下），即可看到该 RDD 如何被缓存的详细信息。

![RDD 存储信息](../images/spark-ui-storage-hundred-ints.png)

执行下面的 Spark 作业，你会看到分区数是如何减少的。

```scala
ints.repartition(2).count
```

![`repartition` 之后的任务数](../images/spark-ui-repartition-2.png)
