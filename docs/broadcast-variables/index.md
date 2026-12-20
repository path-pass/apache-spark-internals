# 广播变量 { #broadcast-variables }

摘自[关于广播变量的官方文档](http://spark.apache.org/docs/latest/programming-guide.html#broadcast-variables)：

> Broadcast variables allow the programmer to keep a read-only variable cached on each machine rather than shipping a copy of it with tasks.
>
> （广播变量让程序员可以在每台机器上缓存一个只读变量，而不是随任务一起发送它的副本。）

文档后面还写道：

> Explicitly creating broadcast variables is only useful when tasks across multiple stages need the same data or when caching the data in deserialized form is important.
>
> （只有当多个阶段的任务需要相同的数据，或者以反序列化形式缓存数据很重要时，显式创建广播变量才有用。）

![把一个值广播到各 executor](../images/sparkcontext-broadcast-executors.png)

Spark 用 `SparkContext` 创建[广播变量](../SparkContext.md#broadcast)，用 [BroadcastManager](BroadcastManager.md) 和 [ContextCleaner](../core/ContextCleaner.md) 管理它们的生命周期。

![SparkContext 借助 BroadcastManager 和 ContextCleaner 进行广播](../images/sparkcontext-broadcastmanager-contextcleaner.png)

不仅 Spark 开发者可以用广播变量高效地分发数据，Spark 自身也经常使用它们。一个非常典型的例子是 [Spark 把任务分发给 executor 执行](../scheduler/DAGScheduler.md#submitMissingTasks)。

其思路是以最高效的方式把转换操作中用到的值从 driver 传给 executor，使这些值只复制一次就能被任务多次使用（而不是每启动一个任务就复制一次）。

## <span id="lifecycle"> 广播变量的生命周期 { #lifecycle-of-broadcast-variable }

广播变量（实际上是 [TorrentBroadcast](TorrentBroadcast.md)）通过 [SparkContext.broadcast](../SparkContext.md#broadcast) 方法创建。

```text
scala> val b = sc.broadcast(1)
b: org.apache.spark.broadcast.Broadcast[Int] = Broadcast(0)
```

!!! tip logging "日志"
    为 [org.apache.spark.storage.BlockManager](../storage/BlockManager.md#logging) logger 启用 `DEBUG` 日志级别，即可调试 `broadcast` 方法。

启用 DEBUG 日志级别后，日志中应出现以下消息：

```text
Put block broadcast_0 locally took  430 ms
Putting block broadcast_0 without replication took  431 ms
Told master about block broadcast_0_piece0
Put block broadcast_0_piece0 locally took  4 ms
Putting block broadcast_0_piece0 without replication took  4 ms
```

广播变量存放在 driver 的 [BlockManager](../storage/BlockManager.md) 中，既作为单个值存一份，又按 [spark.broadcast.blockSize](../configuration-properties.md#spark.broadcast.blockSize) 分块另存一份。

![TorrentBroadcast 把广播值及其分块放入 driver 的 BlockManager](../images/sparkcontext-broadcast-bittorrent-newBroadcast.png)

从 `TorrentBroadcast` 获取[广播值](Broadcast.md#value)时，它会先从本地 [BroadcastManager](BroadcastManager.md) [读取广播数据块](TorrentBroadcast.md#readBroadcastBlock)，如果读取失败，再从本地 [BlockManager](../storage/BlockManager.md#getLocalValues) 读取。只有本地查找都失败时，`TorrentBroadcast` 才会（从其他 executor 上的 `BlockMannager`）[读取广播数据块的分块](TorrentBroadcast.md#readBlocks)，把它们（在本地 `BlockManager` 中）[持久化为单个广播变量](../storage/BlockManager.md#putSingle)，并缓存到 `BroadcastManager` 中。

```text
scala> b.value
res0: Int = 1
```

在 Spark 转换操作中，[Broadcast.value](Broadcast.md#value) 是访问广播变量值的唯一方式。在广播变量被[销毁](Broadcast.md#destroy)之前，随时都可以访问广播值。

启用 DEBUG 日志级别后，日志中应出现以下消息：

```text
Getting local block broadcast_0
Level for block broadcast_0 is StorageLevel(disk, memory, deserialized, 1 replicas)
```

最后，应[销毁](Broadcast.md#destroy)广播变量以释放内存。

```text
b.destroy
```

启用 DEBUG 日志级别后，日志中应出现以下消息：

```text
Removing broadcast 0
Removing block broadcast_0_piece0
Told master about block broadcast_0_piece0
Removing block broadcast_0
```

也可以选择对广播变量[取消持久化](Broadcast.md#unpersist)。

```text
b.unpersist
```

## 简介 { #introduction }

可以用广播变量实现 *map 端 join*，即用 `map` 完成的 join。做法是用 `broadcast` 把查找表分发到集群各节点，然后在 `map` 内部查找（从而隐式地完成 join）。

广播一个值时，它只会被复制到 executor 一次（否则会为各个任务复制多次）。也就是说，如果任务要用到一个很大的值，或者任务数多于 executor 数，广播可以让 Spark 应用程序运行得更快。

似乎出现了一种 Spark 惯用法：把 `broadcast` 和 `collectAsMap` 结合起来，创建一个用于广播的 `Map`。先对一个 RDD 执行 `map` 得到较小的数据集（减少列数，不减少记录数），再依次执行 `collectAsMap` 和 `broadcast`。这样，遍历一个很大的 RDD，将其中的元素映射到已广播的 RDD 时，计算速度会更快。

```text
val acMap = sc.broadcast(myRDD.map { case (a,b,c,b) => (a, c) }.collectAsMap)
val otherMap = sc.broadcast(myOtherRDD.collectAsMap)

myBigRDD.map { case (a, b, c, d) =>
  (acMap.value.get(a).get, otherMap.value.get(c).get)
}.collect
```

如上例所示，尽可能优先使用广播的大型 `HashMap`，并在 `RDD` 中保留用于查找所需数据的键。

## 演示 { #demo }

下面使用一个从有趣的项目到其网站的静态映射，即 `Map[String, String]`，供任务（即转换操作中的闭包，也就是匿名函数）使用。

```text
val pws = Map(
  "Apache Spark" -> "http://spark.apache.org/",
  "Scala" -> "http://www.scala-lang.org/")

val websites = sc.parallelize(Seq("Apache Spark", "Scala")).map(pws).collect
// websites: Array[String] = Array(http://spark.apache.org/, http://www.scala-lang.org/)
```

这种做法可行，但效率很低，因为映射 `pws` 本可以预先存放在 executor 上，现在却要通过网络发送过去。如果有更多任务需要映射 `pws`，就可以通过减少为执行任务而通过网络发送的字节数来提升它们的性能。

这时就该广播变量登场了。

```text
val pwsB = sc.broadcast(pws)
val websites = sc.parallelize(Seq("Apache Spark", "Scala")).map(pwsB.value).collect
// websites: Array[String] = Array(http://spark.apache.org/, http://www.scala-lang.org/)
```

从语义上讲，使用和不使用广播值的两种计算完全相同；但当启动了更多 executor 来执行许多使用映射 `pws` 的任务时，基于广播的那种在性能上更胜一筹。

## 延伸阅读与观看 { #further-reading-or-watching }

* [Map-Side Join in Spark](http://dmtolpeko.com/2015/02/20/map-side-join-in-spark/)
