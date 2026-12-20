# SparkTransportConf 工具 { #sparktransportconf-utility }

## <span id="fromSparkConf"> fromSparkConf { #fromsparkconf }

```scala
fromSparkConf(
  _conf: SparkConf,
  module: String, // (1)
  numUsableCores: Int = 0,
  role: Option[String] = None): TransportConf // (2)
```

1. 给定的 `module` 大多数时候是 `shuffle`，但以下情况除外：
    * 对于 [NettyRpcEnv](../rpc/NettyRpcEnv.md#transportConf)，为 `rpc`
    * 对于 [NettyRpcEnv](../rpc/NettyRpcEnv.md#downloadClient)，为 `files`
2. 只在 [NettyRpcEnv](../rpc/NettyRpcEnv.md#role) 中定义，取值为 `driver` 或 `executor`

`fromSparkConf` 复制（_克隆_）给定的 [SparkConf](../SparkConf.md)。

`fromSparkConf` 为给定的 `module` 设置以下配置属性：

* `spark.[module].io.serverThreads`
* `spark.[module].io.clientThreads`

这些值按以下顺序从属性中查找，直到找到为止（`suffix` 分别为 `serverThreads` 或 `clientThreads`）：

1. `spark.[role].[module].io.[suffix]`
1. `spark.[module].io.[suffix]`

如果都没有找到，`fromSparkConf` 使用默认线程数，它根据给定的 `numUsableCores` 计算，且不超过 `8`。

最后，`fromSparkConf` 用给定的 `module` 和更新后的 `SparkConf` 创建一个 [TransportConf](TransportConf.md)。

以下情况会使用 `fromSparkConf`：

* 在启用配置属性 [spark.shuffle.service.enabled](../external-shuffle-service/configuration-properties.md#spark.shuffle.service.enabled) 的情况下，使用 `SparkEnv` 工具[创建 SparkEnv](../SparkEnv.md#create) 时
* [创建](../external-shuffle-service/ExternalShuffleService.md#transportConf) `ExternalShuffleService` 时
* 调用 `NettyBlockTransferService` 的 [init](../storage/NettyBlockTransferService.md#transportConf) 时
* [创建](../rpc/NettyRpcEnv.md#transportConf) `NettyRpcEnv` 以及从中获取 [downloadClient](../rpc/NettyRpcEnv.md#downloadClient) 时
* [创建](../shuffle/IndexShuffleBlockResolver.md#transportConf) `IndexShuffleBlockResolver` 时
* 调用 `ShuffleBlockPusher` 的 [initiateBlockPush](../shuffle/ShuffleBlockPusher.md#initiateBlockPush) 时
* 调用 `BlockManager` 的 [readDiskBlockFromSameHostExecutor](../storage/BlockManager.md#readDiskBlockFromSameHostExecutor) 时
