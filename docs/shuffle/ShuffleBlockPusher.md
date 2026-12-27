# ShuffleBlockPusher { #shuffleblockpusher }

!!! note "中文版补充"

    英文原版此处为空（FIXME）。本页内容由中文版根据 Spark 4.2.0 源码补写。

`ShuffleBlockPusher` 用于基于推送的 shuffle（push-based shuffle）：map 任务写完 shuffle 数据后，由它把 shuffle 数据块推送到远程 shuffle 服务，供后者合并。

基于推送的 shuffle 由配置属性 `spark.shuffle.push.enabled` 启用（默认值：`false`），并且需要满足以下条件：

* 应用程序运行在 YARN 上
* 启用了外部 shuffle 服务
* 未启用 I/O 加密
* 序列化器支持对序列化后的对象重新定位（例如 `KryoSerializer`）

## 创建实例 { #creating-instance }

创建 `ShuffleBlockPusher` 需要以下参数：

* <span id="conf"> [SparkConf](../SparkConf.md)

[ShuffleWriteProcessor](ShuffleWriteProcessor.md) 写完一个分区后，如果该 shuffle 启用了合并、已有可用的合并服务，且合并尚未完成（finalized），并且使用的是 [IndexShuffleBlockResolver](IndexShuffleBlockResolver.md)，就会创建 `ShuffleBlockPusher` 并[发起推送](#initiateBlockPush)。

## 推送线程池 { #BLOCK_PUSHER_POOL }

`ShuffleBlockPusher` 使用名为 `shuffle-block-push-thread` 的守护线程池推送数据块，因此推送不会占用任务的执行线程。

线程数由配置属性 `spark.shuffle.push.numPushThreads` 指定；未设置时，等于 `spark.executor.cores`（默认值：`1`）。未启用基于推送的 shuffle 时，不会创建线程池。

[Executor](../executor/Executor.md) 停止时会关闭该线程池。

## 发起推送 { #initiateBlockPush }

```scala
initiateBlockPush(
  dataFile: File,
  partitionLengths: Array[Long],
  dep: ShuffleDependency[_, _, _],
  mapIndex: Int): Unit
```

`initiateBlockPush` [把数据文件划分为多个推送请求](#prepareBlockPushRequests)并打乱顺序，避免多个 map 任务同时推送相同的分区范围。

如果没有需要推送的请求，`initiateBlockPush` 直接通知 driver 推送已完成；否则把推送工作提交给[线程池](#BLOCK_PUSHER_POOL)。

## 准备推送请求 { #prepareBlockPushRequests }

```scala
prepareBlockPushRequests(
  numPartitions: Int,
  partitionId: Int,
  shuffleId: Int,
  shuffleMergeId: Int,
  dataFile: File,
  partitionLengths: Array[Long],
  mergerLocs: Seq[BlockManagerId],
  transportConf: TransportConf): Seq[PushRequest]
```

`prepareBlockPushRequests` 按分区范围把数据块分配给各个 shuffle 服务。同一个 shuffle 的所有 map 任务采用相同的分配方式，因此同一分区的数据块会被推送到同一个服务。

数据文件中连续、且目标相同的数据块会合并为一个请求。请求的大小受以下限制：

配置属性 | 默认值 | 说明
---------|--------|-----
`spark.shuffle.push.maxBlockSizeToPush` | `1m` | 大于该值的数据块不推送，仍由 reduce 任务按原方式拉取
`spark.shuffle.push.maxBlockBatchSize` | `3m` | 把多个数据块合并为一个推送请求时的总大小上限。单个数据块即使超过该值，仍会单独推送
`spark.reducer.maxBlocksInFlightPerAddress` | `Int.MaxValue` | 单个请求中的数据块数上限，也是同时推送到同一地址的数据块数上限

空数据块会被跳过。

## 流量控制 { #pushUpToMax }

`ShuffleBlockPusher` 与 [ShuffleBlockFetcherIterator](../storage/ShuffleBlockFetcherIterator.md) 使用相同的配置属性限制传输中的数据：`spark.reducer.maxSizeInFlight`（总字节数）和 `spark.reducer.maxReqsInFlight`（请求数）。当前没有正在传输的数据时，即使下一个请求超过总字节数限制，也会发送。

如果某个地址上正在推送的数据块过多，发往该地址的请求会暂缓，之后优先处理。

一个请求中的所有数据块都处理完后，如果还有剩余请求，会继续推送下一批。

## 错误处理 { #errorHandler }

推送是尽力而为的，异步推送失败不会导致 map 任务失败：

* 与某个地址连接失败（`ConnectException`）时，丢弃队列中发往该地址的请求，继续推送其他地址
* 由 `FileNotFoundException` 引起失败时（shuffle 文件已被删除），不再继续推送
* shuffle 服务返回不应重试的错误（例如数据块到达得太晚）时，不再继续推送

所有请求都处理完后（没有遇到上述后两种错误），`ShuffleBlockPusher` 会通过 [CoarseGrainedExecutorBackend](../executor/CoarseGrainedExecutorBackend.md) 通知 driver，使 [DAGScheduler](../scheduler/DAGScheduler.md) 可以尽早完成 shuffle 合并，而不必总是等待固定的时间。
