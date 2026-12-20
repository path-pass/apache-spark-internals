# ShuffleManager { #shufflemanager }

`ShuffleManager` 是对 [shuffle 管理器](#implementations)的[抽象](#contract)，这些管理器负责管理 shuffle 数据。

`ShuffleManager` 通过配置属性 [spark.shuffle.manager](../configuration-properties.md#spark.shuffle.manager) 指定。

`ShuffleManager` 用于创建 [BlockManager](../storage/BlockManager.md#shuffleManager)。

## 契约 { #contract }

### <span id="getReader"> 获取 ShuffleHandle 的 ShuffleReader { #getting-shufflereader-for-shufflehandle }

```scala
getReader[K, C](
  handle: ShuffleHandle,
  startPartition: Int,
  endPartition: Int,
  context: TaskContext,
  metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C]
```

[ShuffleReader](ShuffleReader.md)，用于读取与给定 [ShuffleHandle](ShuffleHandle.md) 对应的 shuffle 数据

请求以下 `RDD` [计算分区](../rdd/RDD.md#compute)时使用：

* 请求 `CoGroupedRDD` [计算分区](../rdd/CoGroupedRDD.md#compute)时
* 请求 `ShuffledRDD` [计算分区](../rdd/ShuffledRDD.md#compute)时
* 调用 `ShuffledRowRDD`（[Spark SQL]({{ book.spark_sql }}/ShuffledRowRDD)）的 `compute` 计算分区时

### <span id="getReaderForRange"> getReaderForRange { #getreaderforrange }

```scala
getReaderForRange[K, C](
  handle: ShuffleHandle,
  startMapIndex: Int,
  endMapIndex: Int,
  startPartition: Int,
  endPartition: Int,
  context: TaskContext,
  metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C]
```

[ShuffleReader](ShuffleReader.md)，用于从 [ShuffleHandle](ShuffleHandle.md) 对应的 map 输出中读取指定范围内的 reduce 分区数据

请求 `ShuffledRowRDD`（Spark SQL）计算分区时使用

### <span id="getWriter"> 获取 ShuffleHandle 的 ShuffleWriter { #getting-shufflewriter-for-shufflehandle }

```scala
getWriter[K, V](
  handle: ShuffleHandle,
  mapId: Long,
  context: TaskContext,
  metrics: ShuffleWriteMetricsReporter): ShuffleWriter[K, V]
```

[ShuffleWriter](ShuffleWriter.md)，用于写入 [ShuffleHandle](ShuffleHandle.md) 的 shuffle 数据

请求 `ShuffleWriteProcessor` [写入分区](ShuffleWriteProcessor.md#write)时使用

### <span id="registerShuffle"> 注册 ShuffleDependency 的 Shuffle（并获取 ShuffleHandle） { #registering-shuffle-of-shuffledependency-and-getting-shufflehandle }

```scala
registerShuffle[K, V, C](
  shuffleId: Int,
  dependency: ShuffleDependency[K, V, C]): ShuffleHandle
```

按给定的 `shuffleId` 和 [ShuffleDependency](../rdd/ShuffleDependency.md) 注册一个 shuffle，并返回一个 [ShuffleHandle](ShuffleHandle.md)

[创建](../rdd/ShuffleDependency.md#shuffleHandle) `ShuffleDependency`（并向 shuffle 系统注册）时使用

### <span id="shuffleBlockResolver"> ShuffleBlockResolver { #shuffleblockresolver }

```scala
shuffleBlockResolver: ShuffleBlockResolver
```

shuffle 系统的 [ShuffleBlockResolver](ShuffleBlockResolver.md)

以下情况会使用：

* 从 `SortShuffleManager` 获取 [ShuffleHandle 对应的 ShuffleWriter](SortShuffleManager.md#getWriter)、请求其[注销 shuffle](SortShuffleManager.md#unregisterShuffle) 或调用其 [stop](SortShuffleManager.md#stop) 时
* 调用 `BlockManager` 的 [getLocalBlockData](../storage/BlockManager.md#getLocalBlockData) 和 [getHostLocalShuffleData](../storage/BlockManager.md#getHostLocalShuffleData) 时

### <span id="stop"> 停止 ShuffleManager { #stopping-shufflemanager }

```scala
stop(): Unit
```

停止 shuffle 系统

调用 `SparkEnv` 的 [stop](../SparkEnv.md#stop) 时使用

### <span id="unregisterShuffle"> 注销 Shuffle { #unregistering-shuffle }

```scala
unregisterShuffle(
  shuffleId: Int): Boolean
```

注销给定的 shuffle

请求 `BlockManagerSlaveEndpoint` [处理 RemoveShuffle 消息](../storage/BlockManagerSlaveEndpoint.md#RemoveShuffle)时使用

## 实现 { #implementations }

* [SortShuffleManager](SortShuffleManager.md)

## <span id="SparkEnv"> 通过 SparkEnv 访问 ShuffleManager { #accessing-shufflemanager-using-sparkenv }

在 driver 和 executor 上都可以通过 [SparkEnv.shuffleManager](../SparkEnv.md#shuffleManager) 访问 `ShuffleManager`。

```scala
val shuffleManager = SparkEnv.get.shuffleManager
```
