# SortShuffleWriter &mdash; 兜底 ShuffleWriter { #sortshufflewriter-fallback-shufflewriter }

`SortShuffleWriter` 是一种“兜底”的 [ShuffleWriter](ShuffleWriter.md)：从 `SortShuffleManager` 获取 [ShuffleWriter](SortShuffleManager.md#getWriter) 时，如果无法使用更专用的 [BypassMergeSortShuffleWriter](BypassMergeSortShuffleWriter.md) 和 [UnsafeShuffleWriter](UnsafeShuffleWriter.md)，就会使用它。

`SortShuffleWriter[K, V, C]` 是一个参数化类型，其中 `K` 表示键的类型，`V` 表示值的类型，`C` 表示合并值的类型。

## 创建实例 { #creating-instance }

创建 `SortShuffleWriter` 需要以下参数：

* <span id="shuffleBlockResolver"> [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)（未使用）
* <span id="handle"> [BaseShuffleHandle](BaseShuffleHandle.md)
* <span id="mapId"> Map ID
* <span id="context"> [TaskContext](../scheduler/TaskContext.md)
* <span id="shuffleExecutorComponents"> [ShuffleExecutorComponents](ShuffleExecutorComponents.md)

以下情况会创建 `SortShuffleWriter`：

* 从 `SortShuffleManager` 获取与给定 [ShuffleHandle](ShuffleHandle.md) 对应的 [ShuffleWriter](SortShuffleManager.md#getWriter) 时

## <span id="mapStatus"> MapStatus { #mapstatus }

[写入记录](#write)后，`SortShuffleWriter` 使用内部字段 `mapStatus` 保存 [MapStatus](../scheduler/MapStatus.md)。

[写入记录](#write)本身没有返回值，调用 `SortShuffleWriter` 的 [stop](#stop) 时，会使用该字段返回 `MapStatus`。

## <span id="write"> 将记录写入磁盘存储中的 Shuffle 分区文件 { #writing-records-into-shuffle-partitioned-file-in-disk-store }

```scala
write(
  records: Iterator[Product2[K, V]]): Unit
```

`write` 是 [ShuffleWriter](ShuffleWriter.md#write) 抽象的一部分。

`write` 根据 [BaseShuffleHandle](#handle) 所关联的 [ShuffleDependency](BaseShuffleHandle.md#dependency) 中的 [map 端部分聚合](../rdd/ShuffleDependency.md#mapSideCombine)标志创建一个 [ExternalSorter](ExternalSorter.md)。启用该标志时，`ExternalSorter` 会使用聚合器和键的排序规则。

`write` 请求 `ExternalSorter` [插入所有给定的记录](ExternalSorter.md#insertAll)。

`write`……FIXME

## <span id="stop"> 停止 SortShuffleWriter（并计算 MapStatus） { #stopping-sortshufflewriter-and-calculating-mapstatus }

```scala
stop(
  success: Boolean): Option[MapStatus]
```

`stop` 是 [ShuffleWriter](ShuffleWriter.md#stop) 抽象的一部分。

如果输入参数 `success` 为 `true`，`stop` 会打开 [stopping](#stopping) 标志，并返回内部的 [mapStatus](#mapStatus)。

否则，如果 [stopping](#stopping) 标志已经开启，或者输入参数 `success` 为 `false`，`stop` 不返回 `MapStatus`（即返回 `None`）。

最后，`stop` 调用 `ExternalSorter` 的 [stop](ExternalSorter.md#stop)，并在任务指标中累加 shuffle 写入时间。

## <span id="shouldBypassMergeSort"> BypassMergeSortShuffleHandle（作为 ShuffleHandle）的使用条件 { #requirements-of-bypassmergesortshufflehandle-as-shufflehandle }

```scala
shouldBypassMergeSort(
  conf: SparkConf,
  dep: ShuffleDependency[_, _, _]): Boolean
```

以下条件全部满足时，`shouldBypassMergeSort` 返回 `true`：

1. 没有 map 端聚合（给定 [ShuffleDependency](../rdd/ShuffleDependency.md) 的 [mapSideCombine](../rdd/ShuffleDependency.md#mapSideCombine) 标志已关闭)

1. 给定 [ShuffleDependency](../rdd/ShuffleDependency.md) 所用 [Partitioner](../rdd/ShuffleDependency.md#partitioner) 的[分区数](../rdd/Partitioner.md#numPartitions)不超过配置属性 [spark.shuffle.sort.bypassMergeThreshold](../configuration-properties.md#spark.shuffle.sort.bypassMergeThreshold) 的值

否则，`shouldBypassMergeSort` 返回 `false`。

以下情况会使用 `shouldBypassMergeSort`：

* 请求 `SortShuffleManager` [注册 shuffle（并创建 ShuffleHandle）](SortShuffleManager.md#registerShuffle)时

## <span id="stopping"> stopping 标志 { #stopping-flag }

`SortShuffleWriter` 使用内部标志 `stopping` 表示这个 `SortShuffleWriter` 是否已经[停止](#stop)。

## 日志 { #logging }

为 `org.apache.spark.shuffle.sort.SortShuffleWriter` logger 启用 `ALL` 日志级别，即可查看其内部运行情况。

在 `conf/log4j.properties` 中添加以下内容：

```text
log4j.logger.org.apache.spark.shuffle.sort.SortShuffleWriter=ALL
```

参见[日志](../spark-logging.md)。
