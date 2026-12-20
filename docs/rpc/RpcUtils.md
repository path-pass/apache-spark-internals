# RpcUtils { #rpcutils }

## <span id="maxMessageSizeBytes"><span id="MAX_MESSAGE_SIZE_IN_MB"> 最大消息大小 { #maximum-message-size }

```scala
maxMessageSizeBytes(
  conf: SparkConf): Int
```

`maxMessageSizeBytes` 将配置属性 [spark.rpc.message.maxSize](../configuration-properties.md#spark.rpc.message.maxSize) 的值乘以 `1024 * 1024`，换算为字节数。

如果该值超过 `2047` MB，`maxMessageSizeBytes` 会抛出 `IllegalArgumentException`：

```text
spark.rpc.message.maxSize should not be greater than 2047 MB
```

以下情况会使用 `maxMessageSizeBytes`：

* 从 `MapOutputTrackerMaster` 获取 [maxRpcMessageSize](../scheduler/MapOutputTrackerMaster.md#maxRpcMessageSize) 时
* 从 `Executor` 获取 [maxDirectResultSize](../executor/Executor.md#maxDirectResultSize) 时
* 从 `CoarseGrainedSchedulerBackend` 获取 [maxRpcMessageSize](../scheduler/CoarseGrainedSchedulerBackend.md#maxRpcMessageSize) 时

## <span id="makeDriverRef"> makeDriverRef { #makedriverref }

```scala
makeDriverRef(
  name: String,
  conf: SparkConf,
  rpcEnv: RpcEnv): RpcEndpointRef
```

`makeDriverRef`……FIXME

---

以下情况会使用 `makeDriverRef`：

* 创建 [BarrierTaskContext](../barrier-execution-mode/BarrierTaskContext.md#barrierCoordinator) 时
* 在 executor 上使用 `SparkEnv` 工具[创建 SparkEnv](../SparkEnv.md#create) 时
* 创建 [Executor](../executor/Executor.md#heartbeatReceiverRef) 时
* 从 `PluginContextImpl` 获取 `driverEndpoint` 时
